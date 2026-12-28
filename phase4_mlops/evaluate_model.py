import argparse
import json
from pathlib import Path
import pandas as pd
from sklearn.metrics import confusion_matrix, f1_score, roc_auc_score, roc_curve
from sklearn.inspection import permutation_importance


def evaluate(model, path, name, out):
    df = pd.read_csv(path)
    y = df.pop("PurchaseIntent")
    predictions = model.predict(df)
    classes = list(model.classes_)
    probabilities = model.predict_proba(df)[:, classes.index(1)]
    fpr, tpr, thresholds = roc_curve(y, probabilities)
    importance = permutation_importance(model, df, y, scoring="roc_auc", n_repeats=5, random_state=42)
    result = {"model": name, "test_rows": len(df), "roc_auc": roc_auc_score(y, probabilities),
              "f1": f1_score(y, predictions), "confusion_matrix": confusion_matrix(y, predictions, labels=[0, 1]).tolist(),
              "permutation_importance": dict(zip(df.columns, importance.importances_mean.tolist()))}
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"fpr": fpr, "tpr": tpr, "threshold": thresholds}).to_csv(out / "roc_curve.csv", index=False)
    (out / "model_metrics.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    import joblib
    p = argparse.ArgumentParser()
    p.add_argument("--model", required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--path", default="data/ml/test/records.csv")
    p.add_argument("--out", default="evidence")
    args = p.parse_args()
    evaluate(joblib.load(args.model), args.path, args.name, args.out)
