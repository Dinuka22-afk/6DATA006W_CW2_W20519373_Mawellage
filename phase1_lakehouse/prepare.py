import argparse
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

NATIVE = (
    "ProductID", "ProductCategory", "ProductBrand", "ProductPrice",
    "CustomerAge", "CustomerGender", "PurchaseFrequency",
    "CustomerSatisfaction", "PurchaseIntent",
)
SOURCE = "https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset"


def prepare(raw, out, version, licence, accessed):
    files = sorted(Path(raw).glob("*.csv"))
    if not files:
        raise FileNotFoundError("No source CSV files in data/raw")
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    manifest = {"source_url": SOURCE, "publisher": "rabieelkharoua",
                "version": version, "licence": licence, "date_accessed": accessed,
                "files": []}
    for previous in out.glob("native_*.jsonl"):
        previous.unlink()
    for index, path in enumerate(files):
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        count = 0
        with path.open(encoding="utf-8-sig", newline="") as handle, (
            out / f"native_{index}.jsonl"
        ).open("w", encoding="utf-8") as dest:
            reader = csv.DictReader(handle)
            headers = reader.fieldnames or []
            if not set(NATIVE).issubset(headers) or len(headers) != len(set(headers)):
                raise ValueError(f"Unexpected source header: {headers}")
            if set(headers) & {"record_id", "source_file", "source_row", "source_sha256", "ingest_timestamp", "source_url", "source_version", "source_licence"}:
                raise ValueError("Source metadata column collision")
            for count, row in enumerate(reader, 1):
                if None in row or any(v is None for v in row.values()):
                    raise ValueError(f"Malformed CSV record {count} in {path.name}")
                key = hashlib.sha256(f"{path.name}:{count}".encode()).hexdigest()
                row.update(record_id=key, source_file=path.name, source_row=count,
                           source_sha256=digest, source_url=SOURCE, source_version=version,
                           source_licence=licence,
                           ingest_timestamp=datetime.now(timezone.utc).isoformat())
                dest.write(json.dumps(row, ensure_ascii=False) + "\n")
        manifest["files"].append({"name": path.name, "rows": count,
                                  "sha256": digest, "columns": headers})
    manifest["total_rows"] = sum(f["rows"] for f in manifest["files"])
    if not manifest["total_rows"]:
        raise ValueError("Empty dataset")
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps(manifest, indent=2))
    return manifest


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--raw", default="data/raw")
    p.add_argument("--out", default="data/derived")
    p.add_argument("--version", required=True)
    p.add_argument("--licence", required=True)
    p.add_argument("--accessed", required=True)
    prepare(**vars(p.parse_args()))
