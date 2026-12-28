import argparse
import json
from pathlib import Path

import pandas as pd
from sklearn.model_selection import GroupShuffleSplit

FEATURES = ["ProductCategory", "ProductBrand", "ProductPrice", "CustomerAge",
            "CustomerGender", "PurchaseFrequency", "CustomerSatisfaction"]
TARGET = "PurchaseIntent"


def prepare(raw, out):
    paths = sorted(Path(raw).glob("*.csv"))
    if not paths:
        raise FileNotFoundError("No original CSV")
    df = pd.concat([pd.read_csv(p, dtype={"ProductID": str}) for p in paths], ignore_index=True)
    original = len(df)
    df = df.dropna(subset=["ProductID", TARGET]).copy()
    df = df[df[TARGET].isin([0, 1])].reset_index(drop=True)
    if len(df) > 10000:
        df = df.sample(10000, random_state=42).reset_index(drop=True)
    split = GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=42)
    rest_idx, test_idx = next(split.split(df, groups=df.ProductID))
    rest, test = df.iloc[rest_idx], df.iloc[test_idx]
    train_idx, val_idx = next(GroupShuffleSplit(n_splits=1, test_size=0.25, random_state=42)
                              .split(rest, groups=rest.ProductID))
    parts = {"train": rest.iloc[train_idx], "validation": rest.iloc[val_idx], "test": test}
    groups = {name: set(part.ProductID) for name, part in parts.items()}
    assert not groups["train"] & groups["test"] and not groups["train"] & groups["validation"]
    assert not groups["validation"] & groups["test"]
    stats = {"original_rows": original, "selected_rows": len(df), "seed": 42, "splits": {}}
    for name, part in parts.items():
        if part[TARGET].nunique() != 2:
            raise ValueError(f"{name} lacks both classes; inspect group distribution")
        folder = Path(out) / name
        folder.mkdir(parents=True, exist_ok=True)
        part[FEATURES + [TARGET]].to_csv(folder / "records.csv", index=False)
        (folder / "MLTable").write_text("paths:\n  - file: ./records.csv\ntransformations:\n  - read_delimited:\n      delimiter: ','\n      header: all_files_same_headers\n      infer_column_types: true\n", encoding="utf-8")
        stats["splits"][name] = {"rows": len(part), "unique_products": len(groups[name]),
                                 "class_counts": {str(k): int(v) for k, v in part[TARGET].value_counts().items()}}
    (Path(out) / "split_stats.json").write_text(json.dumps(stats, indent=2))
    print(json.dumps(stats, indent=2))
    return stats


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--raw", default="data/raw")
    p.add_argument("--out", default="data/ml")
    prepare(**vars(p.parse_args()))
