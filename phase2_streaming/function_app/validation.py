import json
import math


def validate_line(line):
    row = json.loads(line)
    fields = {k.lower(): v for k, v in row.items()}
    category = fields["category"]
    metric = float(fields["avgmetricvalue"])
    volume = int(fields["eventvolume"])
    latency = float(fields["maxlatencyms"])
    if not isinstance(category, str) or not category.strip() or not math.isfinite(metric):
        raise ValueError("Invalid category or metric")
    if not -1 <= metric <= 1 or volume <= 0 or not math.isfinite(latency) or latency < 0:
        raise ValueError("Invalid window values")
    return {"category": category, "window_end": fields["windowend"], "event_volume": volume,
            "avg_metric_value": metric, "max_latency_ms": latency,
            "alert": metric < 0, "threshold": 0, "policy": "coursework_low_satisfaction"}
