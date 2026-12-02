"""Read-only full-source profile. Python standard library; no Spark required."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import platform
from pathlib import Path
import sys


def missing(value):
    return value is None or (isinstance(value, str) and not value.strip())


def number(value):
    if missing(value):
        return None
    try:
        result = Decimal(str(value).strip())
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def profile(rows, keys):
    columns = sorted(set().union(*(r.keys() for r in rows)))
    return {
        "rows": len(rows),
        "columns": columns,
        "candidate_key": keys,
        "duplicate_keys": len(rows) - len({tuple(r.get(k) for k in keys) for r in rows}),
        "missing_key_rows": sum(any(missing(r.get(k)) for k in keys) for r in rows),
        "missing_by_column": {k: sum(missing(r.get(k)) for r in rows) for k in columns},
        "observed_types": {k: dict(Counter(type(r.get(k)).__name__ for r in rows)) for k in columns},
    }


def main(landing, output):
    landing, output = Path(landing), Path(output)
    output.mkdir(parents=True, exist_ok=True)
    allfiles = sorted(p for p in landing.rglob("*") if p.is_file())
    manifest = [{"path": p.relative_to(landing).as_posix(), "bytes": p.stat().st_size,
                 "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in allfiles]
    csvkeys = {
        "customers_orgs.csv": ["org_id"], "users.csv": ["user_id"],
        "resources.csv": ["resource_id"], "support_tickets.csv": ["ticket_id"],
        "marketing_touches.csv": ["touch_id"], "nps_surveys.csv": ["org_id", "survey_date"],
        "billing_monthly.csv": ["invoice_id"],
    }
    csvrows = {}
    for filename in csvkeys:
        with (landing / filename).open(encoding="utf-8-sig", newline="") as f:
            csvrows[filename] = list(csv.DictReader(f))
    shards, events, malformed = [], [], []
    for p in sorted((landing / "usage_events_stream").glob("*.jsonl")):
        records = []
        for line_number, line in enumerate(p.read_text().splitlines(), 1):
            try:
                row = json.loads(line)
                if not isinstance(row, dict):
                    raise ValueError("Expected JSON object")
                records.append(row)
            except (json.JSONDecodeError, ValueError) as e:
                malformed.append({"file": p.name, "line": line_number, "error": str(e)})
        timestamps = [r["timestamp"] for r in records if r.get("timestamp")]
        shards.append({"file": p.name, "rows": len(records),
                       "min_timestamp": min(timestamps) if timestamps else None,
                       "max_timestamp": max(timestamps) if timestamps else None})
        events.extend(records)
    sources = {n: profile(r, csvkeys[n]) for n, r in csvrows.items()}
    sources["usage_events_stream/*.jsonl"] = profile(events, ["event_id"])
    orgs = {r["org_id"] for r in csvrows["customers_orgs.csv"]}
    resources = {r["resource_id"]: r for r in csvrows["resources.csv"]}
    foreign_keys = {n: sum(r.get("org_id") not in orgs for r in rows)
                    for n, rows in csvrows.items() if n != "customers_orgs.csv"}
    foreign_keys["events_unknown_org"] = sum(r.get("org_id") not in orgs for r in events)
    foreign_keys["events_unknown_resource"] = sum(r.get("resource_id") not in resources for r in events)
    mismatches = {k: sum(r.get(k) != resources[r["resource_id"]].get(k)
                        for r in events if r.get("resource_id") in resources)
                  for k in ["org_id", "service", "region"]}
    rules = {
        "malformed_json_rows": len(malformed),
        "value_as_string": sum(isinstance(r.get("value"), str) for r in events),
        "value_cast_failures_nonempty": sum(not missing(r.get("value")) and number(r.get("value")) is None for r in events),
        "unit_missing_with_value": sum(not missing(r.get("value")) and missing(r.get("unit")) for r in events),
        "negative_cost_below_minus_0_01": sum(number(r.get("cost_usd_increment")) is not None and number(r["cost_usd_increment"]) < Decimal("-0.01") for r in events),
        "usd_fx_not_one": sum(r["currency"] == "USD" and number(r["exchange_rate_to_usd"]) != 1 for r in csvrows["billing_monthly.csv"]),
        "org_nps_outside_minus100_plus100": sum(number(r["nps_score"]) is not None and not -100 <= number(r["nps_score"]) <= 100 for r in csvrows["customers_orgs.csv"]),
        "csat_outside_1_5_assumed_scale": sum(number(r["csat"]) is not None and not 1 <= number(r["csat"]) <= 5 for r in csvrows["support_tickets.csv"]),
        "requests_fractional": sum(r.get("metric") == "requests" and number(r.get("value")) is not None and number(r["value"]) % 1 != 0 for r in events),
    }
    # Simulate only the time boundary risk, not a full Spark execution.
    previous_max = None
    crossing = 0
    for shard in shards:
        if previous_max and shard["min_timestamp"] < previous_max:
            crossing += 1
        if shard["max_timestamp"]:
            previous_max = max(previous_max or shard["max_timestamp"], shard["max_timestamp"])
    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "environment": {"python": sys.version.split()[0], "platform": platform.platform()},
        "landing_bytes": sum(x["bytes"] for x in manifest), "landing_files": len(manifest),
        "csv_total_rows": sum(len(r) for r in csvrows.values()), "event_rows": len(events),
        "event_shards": len(shards), "event_dates": len({r["timestamp"][:10] for r in events}),
        "event_timestamp_min": min(r["timestamp"] for r in events),
        "event_timestamp_max": max(r["timestamp"] for r in events),
        "schema_versions": dict(Counter(str(r.get("schema_version")) for r in events)),
        "schema_v2_first_timestamp": min(r["timestamp"] for r in events if r.get("schema_version") == 2),
        "services": dict(Counter(r.get("service") for r in events)),
        "metrics": dict(Counter(r.get("metric") for r in events)),
        "cost_min": str(min(number(r["cost_usd_increment"]) for r in events)),
        "cost_max": str(max(number(r["cost_usd_increment"]) for r in events)),
        "billing_months": dict(Counter(r["month"] for r in csvrows["billing_monthly.csv"])),
        "billing_currencies": dict(Counter(r["currency"] for r in csvrows["billing_monthly.csv"])),
        "shards_overlapping_prior_max_timestamp": crossing,
        "rules": rules, "unknown_org_refs": foreign_keys,
        "event_resource_mismatches": mismatches, "sources": sources,
    }
    for name, obj in [("source_profile.json", summary), ("landing_manifest.json", manifest),
                      ("stream_shards.json", shards), ("malformed_json.json", malformed)]:
        (output / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n")
    with (output / "source_inventory.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["source", "rows", "column_count", "duplicate_candidate_keys", "missing_key_rows"])
        for n, p in sources.items():
            w.writerow([n, p["rows"], len(p["columns"]), p["duplicate_keys"], p["missing_key_rows"]])
    assert len(events) == sum(x["rows"] for x in shards)
    assert len(manifest) == len(csvkeys) + len(shards)
    print(json.dumps({k: summary[k] for k in ["landing_files", "landing_bytes", "csv_total_rows", "event_rows", "event_shards", "schema_versions", "rules"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--landing", default="data/raw/datalake/landing")
    p.add_argument("--output", default="evidence/profile")
    a = p.parse_args()
    main(a.landing, a.output)
