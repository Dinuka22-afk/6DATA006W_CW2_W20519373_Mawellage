import csv
from pathlib import Path

FIELDS = ("record_id", "product_id", "category", "primary_metric", "secondary_metric",
          "target_label", "event_timestamp", "summary_context", "timestamp_origin")


def run():
    dest = Path("data/derived/adx.csv")
    with open("data/derived/silver.csv", encoding="utf-8", newline="") as f, dest.open(
        "w", encoding="utf-8", newline=""
    ) as out:
        reader = csv.DictReader(f)
        writer = csv.DictWriter(out, fieldnames=FIELDS, extrasaction="ignore")
        writer.writeheader()
        count = 0
        for row in reader:
            row["event_timestamp"] = row["event_timestamp"].replace(" ", "T") + "Z"
            writer.writerow(row)
            count += 1
    print("ADX export records", count)


if __name__ == "__main__":
    run()
