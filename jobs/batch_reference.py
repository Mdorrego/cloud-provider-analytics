"""Local MapReduce equivalent over event history; not a Spark/Gold pipeline.

Costs are accumulated independently of usage-unit validity. A missing/invalid
value or unit makes only the corresponding usage metric unavailable.
"""
import argparse
from collections import defaultdict
import csv
from decimal import Decimal
import json
from pathlib import Path
from profile_sources import number, missing

UNITS = {"requests": "count", "cpu_hours": "hours", "storage_gb_hours": "gb_hours"}


def main(landing, output):
    aggregates = defaultdict(lambda: {"cost": Decimal(0), "requests": Decimal(0),
                                     "events": 0, "valid_requests": 0, "negative_flags": 0})
    input_cost = Decimal(0)
    processed = rejected = 0
    for file in sorted(Path(landing).glob("*.jsonl")):
        for line in file.read_text().splitlines():
            r = json.loads(line)
            cost = number(r.get("cost_usd_increment"))
            if any(missing(r.get(k)) for k in ["event_id", "timestamp", "org_id", "service"]) or cost is None:
                rejected += 1
                continue
            key = (r["org_id"], r["timestamp"][:10], r["service"])
            # MAP -> SHUFFLE BY KEY -> REDUCE (local dictionary in this reference).
            acc = aggregates[key]
            acc["cost"] += cost
            acc["events"] += 1
            acc["negative_flags"] += int(cost < Decimal("-0.01"))
            value = number(r.get("value"))
            if r.get("metric") == "requests" and r.get("unit") == UNITS["requests"] and value is not None:
                acc["requests"] += value
                acc["valid_requests"] += 1
            processed += 1
            input_cost += cost
    out = Path(output)
    out.mkdir(parents=True, exist_ok=True)
    keys = sorted(aggregates)
    with (out / "org_daily_usage_reference.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["org_id", "usage_date", "service", "cost_usd_net_raw", "requests_known", "events", "valid_request_events", "negative_cost_flags"])
        for key in keys:
            a = aggregates[key]
            w.writerow([*key, str(a["cost"]), str(a["requests"]) if a["valid_requests"] else "", a["events"], a["valid_requests"], a["negative_flags"]])
    output_cost = sum((a["cost"] for a in aggregates.values()), Decimal(0))
    assert input_cost == output_cost, "Cost reconciliation failed"
    assert processed == sum(a["events"] for a in aggregates.values()), "Count reconciliation failed"
    result = {"engine": "Python standard library / conceptual MapReduce equivalent",
              "scope": "Exploration reference only; not a Spark pipeline or certified Gold mart",
              "events_processed": processed, "events_rejected": rejected, "aggregate_groups": len(keys),
              "input_cost_usd_net_raw": str(input_cost), "output_cost_usd_net_raw": str(output_cost),
              "cost_reconciled": input_cost == output_cost,
              "negative_costs": "Included in net raw cost and flagged; business validity unresolved",
              "requests": "Only metric=requests and unit=count with numeric value; blank when none known"}
    (out / "batch_summary.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--landing", default="data/raw/datalake/landing/usage_events_stream")
    p.add_argument("--output", default="evidence/batch_reference")
    a = p.parse_args()
    main(a.landing, a.output)
