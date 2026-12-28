import argparse
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

SEED = 42


def session():
    builder = (SparkSession.builder.appName("GlobalMart")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.ansi.enabled", "false")
               .config("spark.sql.shuffle.partitions", "8"))
    if os.getenv("SPARK_MASTER"):
        builder = builder.master(os.environ["SPARK_MASTER"])
    account = os.getenv("ADLS_ACCOUNT")
    packages = []
    if account:
        packages.append("org.apache.hadoop:hadoop-azure:3.3.4")
        builder = builder.config(f"spark.hadoop.fs.azure.account.key.{account}.dfs.core.windows.net",
                                 os.environ["ADLS_KEY"])
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()


def paths(layer):
    account = os.getenv("ADLS_ACCOUNT")
    if account:
        return f"abfss://{layer}@{account}.dfs.core.windows.net"
    return f"data/lake/{layer}"


def silver_map(bronze):
    df = bronze
    for name in ("ProductPrice", "CustomerAge", "CustomerSatisfaction", "PurchaseFrequency"):
        df = df.withColumn(name + "_numeric", F.col(name).cast(DoubleType()))
    df = (df.withColumn("product_id", F.trim("ProductID"))
          .withColumn("category", F.trim("ProductCategory"))
          .withColumn("primary_metric", F.col("ProductPrice_numeric"))
          .withColumn("secondary_metric", F.col("CustomerSatisfaction_numeric"))
          .withColumn("target_label", F.col("PurchaseIntent").cast("int"))
          .withColumn("event_timestamp", F.to_timestamp(F.from_unixtime(
              F.lit(1704067200) + F.pmod(F.xxhash64("record_id", F.lit(SEED)), F.lit(2592000)))))
          .withColumn("timestamp_origin", F.lit("synthetic_seed_42"))
          .withColumn("scd_value", F.col("primary_metric"))
          .withColumn("summary_context", F.concat_ws(" ", F.lit("Brand"), "ProductBrand",
                      F.lit("category"), "category", F.lit("price"),
                      F.col("primary_metric").cast("string"), F.lit("satisfaction"),
                      F.col("secondary_metric").cast("string")))
          .withColumn("context_origin", F.lit("derived_from_native_fields")))
    valid = (F.col("product_id").isNotNull() & (F.length("product_id") > 0)
             & F.col("category").isNotNull() & (F.length("category") > 0)
             & F.col("primary_metric").isNotNull() & ~F.isnan("primary_metric")
             & (F.col("primary_metric") >= 0) & (F.col("primary_metric") < float("inf")) & F.col("secondary_metric").between(1, 5)
             & F.trim("PurchaseIntent").isin("0", "1"))
    return df.filter(F.coalesce(valid, F.lit(False))), df.filter(~F.coalesce(valid, F.lit(False)))


def scd(silver, spark, target, output):
    ordering = Window.partitionBy("product_id").orderBy("source_file", "source_row")
    base = (silver.withColumn("rn", F.row_number().over(ordering)).filter("rn = 1")
            .select("product_id", "scd_value")
            .withColumn("valid_from", F.to_timestamp(F.lit("2024-01-01 00:00:00")))
            .withColumn("valid_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
            .withColumn("change_origin", F.lit("native_baseline")))
    if DeltaTable.isDeltaTable(spark, target):
        raise RuntimeError("SCD target exists. Preserve history or use a new run path.")
    base.write.format("delta").mode("errorifexists").save(target)
    base.orderBy("product_id").limit(10).show(truncate=False)
    base.write.mode("overwrite").parquet(str(output / "scd_before"))
    changes = (base.orderBy("product_id").limit(500)
               .select("product_id", F.round(F.col("scd_value") * 1.05 + 0.01, 2).alias("scd_value"))
               .withColumn("valid_from", F.to_timestamp(F.lit("2024-02-01 00:00:00")))
               .withColumn("change_origin", F.lit("synthetic_price_change")))
    table = DeltaTable.forPath(spark, target)
    current = table.toDF().filter("is_current")
    changed = changes.alias("s").join(current.alias("t"), "product_id").filter(
        F.col("s.scd_value") != F.col("t.scd_value")).select("s.*").cache()
    changed_count = changed.count()
    staged = (changes.withColumn("merge_key", F.col("product_id"))
              .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string"))))
    (table.alias("t").merge(staged.alias("s"), "t.product_id = s.merge_key AND t.is_current = true")
     .whenMatchedUpdate(condition="t.scd_value <> s.scd_value AND s.valid_from > t.valid_from",
                        set={"is_current": "false", "valid_to": "s.valid_from"})
     .whenNotMatchedInsert(values={"product_id": "s.product_id", "scd_value": "s.scd_value",
                                  "valid_from": "s.valid_from", "valid_to": "CAST(NULL AS TIMESTAMP)",
                                  "is_current": "true", "change_origin": "s.change_origin"})
     .execute())
    after = table.toDF()
    invalid = after.groupBy("product_id").agg(F.sum(F.col("is_current").cast("int")).alias("active")).filter("active <> 1")
    assert invalid.count() == 0
    closed_count = after.filter("NOT is_current").count()
    assert closed_count == changed_count
    assert after.filter("is_current AND valid_to IS NOT NULL").count() == 0
    assert after.filter("NOT is_current AND (valid_to IS NULL OR valid_to <= valid_from)").count() == 0
    after.orderBy("product_id", "valid_from").show(20, truncate=False)
    after.write.mode("overwrite").parquet(str(output / "scd_history"))
    print(json.dumps({"changed_products": changed_count, "closed_versions": closed_count}))


def run(input_path, run_id):
    spark = session()
    output = Path("data/derived")
    output.mkdir(parents=True, exist_ok=True)
    try:
        bronze = spark.read.json(input_path)
        bronze_path = f"{paths('bronze')}/{run_id}/records"
        silver_path = f"{paths('silver')}/{run_id}/records"
        gold_path = f"{paths('gold')}/{run_id}/metrics"
        bronze.write.format("delta").mode("errorifexists").save(bronze_path)
        bronze = spark.read.format("delta").load(bronze_path)
        good, rejected = silver_map(bronze)
        good.write.format("delta").partitionBy("category").mode("errorifexists").save(silver_path)
        rejected.write.format("delta").mode("errorifexists").save(f"{paths('silver')}/{run_id}/rejected")
        silver = spark.read.format("delta").load(silver_path)
        assert silver.count() == silver.select("record_id").distinct().count()
        assert bronze.count() == silver.count() + rejected.count()
        gold = silver.groupBy("category", "product_id").agg(
            F.count("*").alias("record_count"), F.avg("primary_metric").alias("primary_metric"),
            F.avg("secondary_metric").alias("secondary_metric"),
            F.avg("target_label").alias("positive_target_rate"))
        gold.write.format("delta").mode("errorifexists").save(gold_path)
        gold.write.mode("overwrite").parquet(str(output / "gold_parquet"))
        silver.orderBy("source_file", "source_row").toPandas().to_csv(output / "silver.csv", index=False)
        print(json.dumps({"bronze": bronze.count(), "silver": silver.count(),
                          "rejected": rejected.count(), "gold": gold.count(),
                          "paths": [bronze_path, silver_path, gold_path]}))
        scd(silver, spark, f"{paths('gold')}/{run_id}/Dim_ProductState", output)
        from phase1_lakehouse.plans import compare
        compare(silver)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/derived/native_*.jsonl")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    run(args.input, args.run_id)
