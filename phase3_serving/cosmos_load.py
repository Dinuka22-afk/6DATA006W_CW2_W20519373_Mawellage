import argparse
import csv
import json
import os
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def documents(path, cap=1000):
    with open(path, newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    rows.sort(key=lambda r: (r["source_file"], int(r["source_row"])))
    full = Counter(r["product_id"] for r in rows)
    cats = Counter(r["category"] for r in rows)
    print(json.dumps({"all_silver_rows": len(rows), "product_cardinality": len(full),
                      "max_product_rows": max(full.values(), default=0),
                      "category_cardinality": len(cats), "max_category_rows": max(cats.values(), default=0)}))
    return [{"id": r["record_id"], "product_id": r["product_id"], "category": r["category"],
             "primary_metric": float(r["primary_metric"]), "secondary_metric": float(r["secondary_metric"]),
             "target_label": int(r["target_label"])} for r in rows[:cap]]


def connect():
    from azure.cosmos import CosmosClient
    return CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])


def container(client):
    return client.get_database_client(os.environ.get("COSMOS_DATABASE", "globalmart")).get_container_client(
        os.environ.get("COSMOS_CONTAINER", "products"))


def benchmark(c, sample):
    def measure(name, operation):
        charges = []

        def capture(headers, _body):
            if "x-ms-request-charge" in headers:
                charges.append(float(headers["x-ms-request-charge"]))
        result = operation(capture)
        if not charges:
            raise RuntimeError(f"No request charge for {name}")
        return {"operation": name, "items": len(result), "request_units": sum(charges),
                "responses": len(charges)}

    return [
        measure("point_read", lambda hook: [c.read_item(
            sample["id"], partition_key=sample["product_id"], response_hook=hook)]),
        measure("projected_single_partition", lambda hook: list(c.query_items(
            query="SELECT c.id,c.secondary_metric FROM c WHERE c.product_id=@p",
            parameters=[{"name": "@p", "value": sample["product_id"]}],
            partition_key=sample["product_id"], response_hook=hook))),
        measure("cross_partition_secondary_metric", lambda hook: list(c.query_items(
            query="SELECT c.id,c.product_id,c.secondary_metric FROM c WHERE c.secondary_metric <= @x",
            parameters=[{"name": "@x", "value": 2}], enable_cross_partition_query=True,
            response_hook=hook))),
    ]


def run(path):
    from azure.cosmos import PartitionKey
    docs = documents(path)
    if not docs:
        raise ValueError("No documents")
    with connect() as client:
        db = client.create_database_if_not_exists(os.environ.get("COSMOS_DATABASE", "globalmart"))
        c = db.create_container_if_not_exists(id=os.environ.get("COSMOS_CONTAINER", "products"),
                                             partition_key=PartitionKey(path="/product_id"))
        if c.read()["partitionKey"]["paths"] != ["/product_id"]:
            raise ValueError("Incorrect partition key")
        with ThreadPoolExecutor(max_workers=8) as pool:
            for result in pool.map(c.upsert_item, docs):
                print("upserted", result["id"])
        print("upsert count", len(docs))
        results = []
        for repeat in range(3):
            results.extend({"trial": repeat + 1, **r} for r in benchmark(c, docs[0]))
        print(json.dumps(results, indent=2))
        Path("evidence").mkdir(exist_ok=True)
        Path("evidence/ru_results.json").write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--path", default="data/derived/silver.csv")
    run(p.parse_args().path)
