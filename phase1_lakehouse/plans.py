from time import perf_counter
from pyspark.sql import functions as F


def compare(silver):
    fields = silver.select("category", "ProductBrand", "secondary_metric")
    rdd = (fields.rdd.filter(lambda r: r.secondary_metric <= 2)
           .map(lambda r: ((r.category, r.ProductBrand), 1)).reduceByKey(lambda a, b: a + b))
    print(rdd.toDebugString().decode())
    start = perf_counter()
    rdd_result = dict(rdd.collect())
    print("RDD seconds", perf_counter() - start)
    df = fields.filter("secondary_metric <= 2").groupBy("category", "ProductBrand").agg(
        F.count("*").alias("n"))
    df.explain(extended=True)
    start = perf_counter()
    result = {(r.category, r.ProductBrand): r.n for r in df.collect()}
    print("DataFrame seconds", perf_counter() - start)
    df.explain(extended=True)
    assert rdd_result == result
    print("Equivalent grouped outputs", len(result))
