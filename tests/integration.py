"""Behavior tests: independent reconciliations, restart, watermark, invalids, backfill."""
import copy
import json
import shutil
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "jobs"))
from pipeline import (LANDING, save_json, spark_session, run_stream, conform,
                      build_gold, verify_landing)


def main():
    summary = json.loads((ROOT / "run/evidence/summary.json").read_text())
    independent = {"observed": Decimal(0), "eligible": Decimal(0), "requests": Decimal(0),
                   "carbon": Decimal(0), "tokens": 0, "events": 0}
    all_events = []
    for f in sorted((LANDING / "usage_events_stream").glob("*.jsonl")):
        for line in f.read_text().splitlines():
            e = json.loads(line)
            all_events.append(e)
            cost = Decimal(str(e["cost_usd_increment"]))
            independent["events"] += 1
            independent["observed"] += cost
            if cost >= Decimal("-0.01"):
                independent["eligible"] += cost
            if e["metric"] == "requests" and e.get("unit") == "count" and e.get("value") is not None:
                independent["requests"] += Decimal(str(e["value"]))
            if e.get("schema_version") == 2 and e.get("carbon_kg") is not None:
                independent["carbon"] += Decimal(str(e["carbon_kg"]))
            if e.get("schema_version") == 2 and e["service"] == "genai" and e.get("genai_tokens") is not None:
                independent["tokens"] += e["genai_tokens"]
    totals = summary["gold"]["totals"]
    for a, b in [("observed", "observed_cost_usd"), ("eligible", "eligible_cost_usd"),
                 ("requests", "requests"), ("carbon", "carbon_kg"), ("tokens", "genai_tokens"), ("events", "event_count")]:
        assert Decimal(str(independent[a])) == Decimal(str(totals[b])), (a, independent[a], totals[b])
    restart = json.loads((ROOT / "run/evidence/rerun_idempotency.json").read_text())
    assert restart["equal"] and restart["new_input_rows"] == 0
    assert restart["bronze_before"] == restart["bronze_after"] == independent["events"]
    assert summary["serving"]["idempotent"]
    assert summary["serving"]["expected"] == summary["serving"]["after_retry"]
    manifest = json.loads((ROOT / "run/evidence/landing_manifest.json").read_text())
    verify_landing(manifest)

    case = ROOT / "test_run"
    if case.exists():
        shutil.rmtree(case)
    source, lake, evidence = case / "source", case / "datalake", case / "evidence"
    source.mkdir(parents=True)
    evidence.mkdir()
    for name in ["customers_orgs", "resources"]:
        shutil.copytree(ROOT / "run/datalake/bronze" / name, lake / "bronze" / name)

    template = copy.deepcopy(all_events[0])
    def event(key, ts, **changes):
        e = copy.deepcopy(template)
        e.update(event_id=key, timestamp="2025-07-03T" + ts + "Z", metric="requests", value="10", unit="count",
                 cost_usd_increment=2.5, schema_version=2, carbon_kg=0.1)
        e.pop("genai_tokens", None)
        e.update(changes)
        e.update(_landing_source_file="controlled_fixture", _source_sha256="fixture", _raw_payload=json.dumps(e))
        return e

    a = event("test_a", "00:00:00", schema_version=1)
    a.pop("carbon_kg")
    b = event("test_b", "00:30:00", cost_usd_increment=-0.5, unit=None, value="15")
    c = event("test_c", "06:00:00", cost_usd_increment="invalid", value="invalid")
    d = event("test_late", "00:01:00", cost_usd_increment=1.0)
    genai = copy.deepcopy(next(e for e in all_events if e["service"] == "genai"))
    genai.update(event_id="test_genai", timestamp="2025-07-03T05:50:00Z", value="4", unit="count", metric="requests",
                 cost_usd_increment=1.2, schema_version=2, genai_tokens=250, carbon_kg=0.2,
                 _landing_source_file="controlled_fixture", _source_sha256="fixture")
    genai["_raw_payload"] = json.dumps(genai)
    stages = [[a], [a, b], [c], [d, genai], [event(None, "06:01:00"), "{malformed"]]
    spark = spark_session("integration-behavior-tests")
    progress = []
    try:
        for index, records in enumerate(stages):
            p = source / f"batch_{index}.jsonl"
            temp = p.with_name("_" + p.name)
            temp.write_text("\n".join(r if isinstance(r, str) else json.dumps(r) for r in records) + "\n")
            temp.rename(p)
            progress.append(run_stream(spark, source, lake, case / "checkpoints", "test"))
        audit = spark.read.parquet(str(lake / "bronze/usage_audit"))
        bronze = spark.read.parquet(str(lake / "bronze/usage_events"))
        assert audit.count() == 8, audit.count()
        ids = {r[0] for r in bronze.select("event_id").collect()}
        assert ids == {"test_a", "test_b", "test_c", "test_genai"}, ids
        dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                      for stage in progress for p in stage["usage_events"] for op in p.get("stateOperators", []))
        duplicates = sum(op.get("customMetrics", {}).get("numDroppedDuplicateRows", 0)
                         for stage in progress for p in stage["usage_events"] for op in p.get("stateOperators", []))
        assert dropped >= 1, dropped
        quality = conform(spark, lake, evidence)
        rows = {r["event_id"]: r.asDict() for r in spark.read.parquet(str(lake / "silver/usage_events")).collect()}
        assert rows["test_a"]["value"] == Decimal("10")
        assert rows["test_a"]["carbon_kg"] is None
        assert rows["test_b"]["cost_eligible"] is None and rows["test_b"]["usage_value"] is None
        assert rows["test_b"]["cost_usd_increment"] == Decimal("-0.5")
        assert "VALUE_WITHOUT_UNIT" in rows["test_b"]["quality_flags"]
        assert "COST_BELOW_MIN" in rows["test_b"]["quality_flags"]
        assert rows["test_c"]["value"] is None and "VALUE_CAST_FAILED" in rows["test_c"]["quality_flags"]
        assert rows["test_genai"]["genai_tokens"] == 250
        assert quality["duplicate_event_ids"] == 1
        assert quality["stream_not_accepted"] == 1
        assert quality["rules"]["EVENT_ID_NULL"] == 2  # explicit null and malformed JSON
        quarantined = spark.read.parquet(str(lake / "quarantine/usage_events"))
        corrupt = quarantined.filter("array_contains(quality_flags, 'JSON_INVALID')").first()
        assert corrupt["_raw_payload"] == "{malformed" and corrupt["source_file"]
        before = build_gold(spark, lake, evidence)
        recovered = conform(spark, lake, evidence, backfill=True)
        after = build_gold(spark, lake, evidence)
        assert recovered["events"] == 5 and recovered["eligible_events"] == 5
        assert Decimal(str(after["totals"]["observed_cost_usd"])) - Decimal(str(before["totals"]["observed_cost_usd"])) == Decimal("1")
        report = {"status": "PASS", "independent_full_dataset_totals": independent,
                  "checkpoint_restart_no_new_rows": True, "real_cassandra_readback_and_retry": True,
                  "landing_hashes_preserved": True, "fixture_raw": 8, "fixture_stream_unique": len(ids),
                  "dropped_by_watermark": dropped, "duplicates_metric": duplicates,
                  "null_v1_preserved": True, "numeric_string_cast": True, "invalid_cast_quarantined": True,
                  "negative_cost_flagged_and_preserved": True, "unit_rule_enforced": True,
                  "malformed_and_null_id_quarantined": True, "backfill_recovered": 1,
                  "backfill_eligible_events": recovered["eligible_events"]}
        save_json(ROOT / "run/evidence/tests.json", report)
        save_json(ROOT / "run/evidence/controlled_stream_progress.json", progress)
        print(json.dumps(report, default=str, indent=2))
    finally:
        spark.stop()
    verify_landing(manifest)


if __name__ == "__main__":
    main()
