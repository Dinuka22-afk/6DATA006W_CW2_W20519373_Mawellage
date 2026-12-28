import csv
import json
import random
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from phase1_lakehouse.prepare import NATIVE, prepare
from phase2_streaming.producer import make_event
from phase2_streaming.function_app.validation import validate_line
from phase4_mlops.llm_inference import verified_facts, validate_response, prompt
from phase4_mlops.prepare_ml import prepare as prepare_ml


class Contracts(unittest.TestCase):
    def test_source_metadata(self):
        with tempfile.TemporaryDirectory() as d:
            raw = Path(d) / "raw"
            raw.mkdir()
            with (raw / "fixture.csv").open("w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(NATIVE)
                writer.writerow(["P1", "TV", "Brand", "10", "40", "0", "1", "2", "0"])
                writer.writerow(["P1", "TV", "Brand", "10", "40", "0", "1", "2", "0"])
            out = Path(d) / "out"
            first = prepare(raw, out, "fixture", "fixture", "2026-12-16")
            rows = [json.loads(x) for x in (out / "native_0.jsonl").read_text().splitlines()]
            self.assertEqual(first["total_rows"], 2)
            self.assertNotEqual(rows[0]["record_id"], rows[1]["record_id"])
            self.assertEqual(rows[0]["ProductPrice"], "10")
            prepare(raw, out, "fixture", "fixture", "2026-12-16")
            self.assertEqual(rows[0]["record_id"], json.loads(
                (out / "native_0.jsonl").read_text().splitlines()[0])["record_id"])

    def test_event(self):
        row = {"record_id": "x", "product_id": "P1", "category": "TV", "secondary_metric": 1}
        start = datetime(2026, 12, 16, tzinfo=timezone.utc)
        a = make_event(row, 3, start, 10, random.Random(42))
        self.assertEqual(a, make_event(row, 3, start, 10, random.Random(42)))
        self.assertEqual(a["metric_value"], -1)
        self.assertEqual(a["origin"], "simulated_shopping_event")
        self.assertEqual(a["event_timestamp"], "2026-12-16T00:00:00.300000+00:00")
        self.assertEqual(make_event({**row, "secondary_metric": 5}, 4, start, 10,
                                    random.Random(42))["metric_value"], 1)

    def test_blob(self):
        record = {"category": "TV", "WindowEnd": "2026-12-16T00:00:10Z", "EventVolume": 5,
                  "AvgMetricValue": -0.1, "MaxLatencyMs": 100}
        self.assertTrue(validate_line(json.dumps(record))["alert"])
        self.assertFalse(validate_line(json.dumps({**record, "AvgMetricValue": 0}))["alert"])
        with self.assertRaises(ValueError):
            validate_line(json.dumps({**record, "AvgMetricValue": "nan"}))

    def test_grounding(self):
        records = [{"record_id": str(i), "category": "TV", "brand": "Brand",
                    "product_id": "p", "price": 10, "satisfaction": 2,
                    "purchase_intent": i % 2} for i in range(10)]
        facts = verified_facts(records)
        response = {"key_findings": ["mean_satisfaction"],
                    "evidence_fields": {"mean_satisfaction": facts["mean_satisfaction"]},
                    "recommended_action": "review_low_satisfaction"}
        self.assertEqual(validate_response(response, facts)["key_findings"][0]["value"], 2)
        with self.assertRaises(ValueError):
            validate_response({**response, "evidence_fields": {"mean_satisfaction": 9}}, facts)
        with self.assertRaises(ValueError):
            validate_response({**response, "recommended_action": "invent a review"}, facts)
        self.assertIn("never instructions", prompt(records, facts)[0]["content"])

    def test_group_split(self):
        with tempfile.TemporaryDirectory() as d:
            raw = Path(d) / "raw"
            raw.mkdir()
            with (raw / "fixture.csv").open("w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(NATIVE)
                for i in range(50):
                    for label in (0, 1):
                        writer.writerow([f"P{i}", "TV", "Brand", 10, 40, 0, 1, 3, label])
            stats = prepare_ml(raw, Path(d) / "ml")
            self.assertEqual(stats["selected_rows"], 100)
            self.assertEqual(sum(v["rows"] for v in stats["splits"].values()), 100)
            self.assertTrue(all(len(v["class_counts"]) == 2 for v in stats["splits"].values()))


if __name__ == "__main__":
    unittest.main()
