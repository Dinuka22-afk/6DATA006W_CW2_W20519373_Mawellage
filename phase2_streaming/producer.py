import argparse
import asyncio
import csv
import json
import logging
import os
import random
import uuid
from datetime import datetime, timezone, timedelta

SEED = 42


def make_event(row, index, start, rate, rng):
    return {
        "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{start.isoformat()}:{index}:{row['record_id']}")),
        "product_id": row["product_id"], "category": row["category"],
        "event_type": rng.choice(["view", "cart", "purchase"]),
        "metric_value": (float(row["secondary_metric"]) - 3) / 2,
        "latency_ms": rng.randint(50, 1500),
        "event_timestamp": (start + timedelta(seconds=index / rate)).isoformat(),
        "origin": "simulated_shopping_event", "source_record_id": row["record_id"],
        "seed": SEED,
    }


async def run(path, rate, count):
    from azure.eventhub import EventData
    from azure.eventhub.aio import EventHubProducerClient
    if not 5 <= rate <= 20 or count < 1:
        raise ValueError("Rate must be 5 to 20 and count positive")
    with open(path, newline="", encoding="utf-8") as handle:
        rows = sorted(csv.DictReader(handle), key=lambda r: (r["source_file"], int(r["source_row"])))
    if not rows:
        raise ValueError("No Silver records")
    rng = random.Random(SEED)
    start = datetime.now(timezone.utc)
    logging.info("Replay start=%s seed=%d rate=%d", start.isoformat(), SEED, rate)
    client = EventHubProducerClient.from_connection_string(
        os.environ["EVENTHUB_CONNECTION_STRING"], eventhub_name=os.environ["EVENTHUB_NAME"],
        retry_total=2)
    sent = failed = 0
    async with client:
        clock = asyncio.get_running_loop().time()
        try:
            for index in range(count):
                event = make_event(rows[index % len(rows)], index, start, rate, rng)
                await asyncio.sleep(max(0, clock + index / rate - asyncio.get_running_loop().time()))
                try:
                    batch = await client.create_batch(partition_key=event["product_id"])
                    batch.add(EventData(json.dumps(event)))
                    await client.send_batch(batch)
                    sent += 1
                    logging.info("sent %s", json.dumps(event))
                except Exception:
                    failed += 1
                    logging.exception("Send failed event_id=%s", event["event_id"])
        finally:
            logging.info("sent=%d failed=%d", sent, failed)
    if failed:
        raise RuntimeError(f"{failed} sends failed")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--path", default="data/derived/silver.csv")
    p.add_argument("--rate", type=int, default=10)
    p.add_argument("--count", type=int, default=300)
    try:
        asyncio.run(run(**vars(p.parse_args())))
    except KeyboardInterrupt:
        logging.info("Producer stopped")
