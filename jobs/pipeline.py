"""Second partial: real Spark batch/streaming, data quality, Gold and Cassandra.

All business transforms are Spark expressions. Python only stages the finite
teaching replay, coordinates jobs and transfers the small Gold mart to CQL.
"""
import argparse
import hashlib
import json
import os
import shutil
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F, types as T

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data/raw/datalake/landing"
SERVICES = ["compute", "storage", "database", "networking", "analytics", "genai"]
DECIMAL = T.DecimalType(24, 6)
RAW_FIELDS = ["event_id", "timestamp", "org_id", "resource_id", "service", "region",
              "metric", "value", "unit", "cost_usd_increment", "schema_version",
              "carbon_kg", "genai_tokens", "_landing_source_file", "_source_sha256",
              "_raw_payload", "_corrupt_record"]
EVENT_SCHEMA = T.StructType([T.StructField(c, T.StringType(), True) for c in RAW_FIELDS])
BATCH_COLUMNS = {
    "customers_orgs": "org_id org_name industry hq_region plan_tier is_enterprise signup_date sales_rep lifecycle_stage marketing_source nps_score",
    "users": "user_id org_id email role active created_at last_login",
    "billing_monthly": "invoice_id org_id month subtotal credits taxes currency exchange_rate_to_usd",
    "resources": "resource_id org_id service region created_at state tags_json",
}
BATCH_KEYS = {"customers_orgs": "org_id", "users": "user_id",
              "billing_monthly": "invoice_id", "resources": "resource_id"}


def save_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False, default=str) + "\n")


def spark_session(name="cloud-provider-entrega2"):
    spark = (SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[2]"))
             .appName(name).config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_snapshot(df, path, partitions=()):
    """Single-writer local publish: build first, swap only after Spark succeeds."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.parent / ("_staging_" + path.name + "_" + uuid.uuid4().hex)
    backup = path.parent / ("_previous_" + path.name)
    try:
        writer = df.coalesce(1).write.mode("overwrite")
        if partitions:
            writer = writer.partitionBy(*partitions)
        writer.parquet(str(staged))
        if backup.exists():
            shutil.rmtree(backup)
        if path.exists():
            path.rename(backup)
        try:
            staged.rename(path)
        except BaseException:
            if backup.exists():
                backup.rename(path)
            raise
        if backup.exists():
            shutil.rmtree(backup)
    finally:
        if staged.exists():
            shutil.rmtree(staged)


def prepare_replay(destination, chunk_size=3600):
    """Chronological *derived* replay; original JSONL bytes are never changed."""
    destination = Path(destination)
    records, manifest = [], []
    for path in sorted(LANDING.rglob("*")):
        if not path.is_file():
            continue
        blob = path.read_bytes()
        rel = str(path.relative_to(LANDING))
        digest = hashlib.sha256(blob).hexdigest()
        manifest.append({"path": rel, "bytes": len(blob), "sha256": digest})
        if path.suffix == ".jsonl":
            for line in blob.decode("utf-8").splitlines():
                if not line.strip():
                    continue
                event = json.loads(line)
                event.update(_landing_source_file=rel, _source_sha256=digest,
                             _raw_payload=line)
                records.append(event)
    records.sort(key=lambda e: (e.get("timestamp", ""), e.get("event_id", "")))
    destination.mkdir(parents=True, exist_ok=True)
    expected = set()
    for index, start in enumerate(range(0, len(records), chunk_size)):
        target = destination / f"replay_{index:04d}.jsonl"
        expected.add(target.name)
        blob = ("\n".join(json.dumps(e, ensure_ascii=False) for e in records[start:start+chunk_size]) + "\n").encode()
        if target.exists():
            if target.read_bytes() != blob:
                raise ValueError(f"Replay changed: use a NEW run directory: {target}")
        else:
            temporary = target.with_name("_" + target.name)
            temporary.write_bytes(blob)
            temporary.rename(target)
        # Spark's file source orders by modification time, not by filename.
        os.utime(target, (1700000000 + index, 1700000000 + index))
    if {p.name for p in destination.glob("*.jsonl")} != expected:
        raise ValueError("Unexpected files in replay; use a new run directory")
    return {"files": manifest, "file_count": len(manifest), "event_count": len(records),
            "landing_bytes": sum(m["bytes"] for m in manifest), "replay_files": len(expected)}


def ingest_batch(spark, lake):
    stats = {}
    for name, columns in BATCH_COLUMNS.items():
        fields = columns.split()
        schema = T.StructType([T.StructField(c, T.StringType()) for c in fields])
        df = (spark.read.schema(schema).option("header", True).option("escape", '"').option("mode", "FAILFAST")
              .csv(str(LANDING / (name + ".csv"))))
        raw_count = df.count()
        key = BATCH_KEYS[name]
        if df.filter(F.col(key).isNull()).count():
            raise ValueError(f"{name}: missing natural key; promotion blocked")
        duplicates = df.groupBy(key).count().filter("count > 1").count()
        if duplicates:
            raise ValueError(f"{name}: conflicting snapshot keys; promotion blocked")
        df = df.dropDuplicates([key])
        date_cols = [c for c in ["signup_date", "month"] if c in fields]
        timestamp_cols = [c for c in ["created_at", "last_login"] if c in fields]
        numeric_cols = [c for c in ["nps_score", "subtotal", "credits", "taxes", "exchange_rate_to_usd"] if c in fields]
        for c in date_cols + timestamp_cols + numeric_cols:
            df = df.withColumn(c + "_raw", F.col(c))
            dtype = "date" if c in date_cols else ("timestamp" if c in timestamp_cols else "decimal(24,6)")
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` as {dtype})"))
        for c in [x for x in ["active", "is_enterprise"] if x in fields]:
            df = df.withColumn(c + "_raw", F.col(c)).withColumn(c, F.lower(F.col(c)).cast("boolean"))
        df = (df.withColumn("ingest_ts", F.current_timestamp())
              .withColumn("snapshot_date", F.current_date())
              .withColumn("source_file", F.lit(name + ".csv"))
              .withColumn("source_sha256", F.lit(hashlib.sha256((LANDING / (name + ".csv")).read_bytes()).hexdigest())))
        if name == "billing_monthly":
            df = df.withColumn("billing_month", F.date_format("month", "yyyy-MM"))
        partition = "billing_month" if name == "billing_monthly" else "snapshot_date"
        write_snapshot(df, lake / "bronze" / name, [partition])
        stats[name] = {"input": raw_count, "bronze": spark.read.parquet(str(lake / "bronze" / name)).count(), "duplicate_keys": duplicates}
    return stats


def normalize_events(df):
    for field in ["value", "cost_usd_increment", "carbon_kg", "genai_tokens", "schema_version", "timestamp"]:
        df = df.withColumnRenamed(field, field + "_raw")
    for field in ["value", "cost_usd_increment", "carbon_kg"]:
        df = df.withColumn(field, F.expr(f"try_cast({field}_raw as decimal(24,6))"))
    df = (df.withColumn("genai_tokens", F.expr("try_cast(genai_tokens_raw as bigint)"))
          .withColumn("schema_version", F.expr("try_cast(schema_version_raw as int)"))
          .withColumn("event_ts", F.expr("try_cast(timestamp_raw as timestamp)")))
    for field in ["event_id", "org_id", "resource_id"]:
        df = df.withColumn(field, F.when(F.length(F.trim(F.col(field))) > 0, F.trim(F.col(field))))
    for field in ["service", "region", "metric", "unit"]:
        df = df.withColumn(field, F.when(F.length(F.trim(F.col(field))) > 0, F.lower(F.trim(F.col(field)))))
    return (df.withColumn("source_file", F.coalesce(F.col("_landing_source_file"), F.input_file_name()))
            .withColumn("_raw_payload", F.coalesce(F.col("_raw_payload"), F.col("_corrupt_record")))
            .withColumn("source_sha256", F.col("_source_sha256"))
            .withColumn("ingest_ts", F.current_timestamp())
            .withColumn("ingest_date", F.current_date())
            .withColumn("event_date", F.to_date("event_ts"))
            .withColumn("contract_version", F.lit("2.0")))


def stream_frame(spark, source):
    return normalize_events(spark.readStream.schema(EVENT_SCHEMA)
                            .option("mode", "PERMISSIVE")
                            .option("columnNameOfCorruptRecord", "_corrupt_record")
                            .option("maxFilesPerTrigger", 1)
                            .json(str(source)))


def valid_identity(df):
    return df.filter(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull()
                     & F.col("_corrupt_record").isNull())


def run_stream(spark, source, lake, checkpoints, label):
    progress = {}
    for name, df in [("usage_audit", stream_frame(spark, source)),
                     ("usage_events", valid_identity(stream_frame(spark, source))
                      .withWatermark("event_ts", "2 hours")
                      .dropDuplicatesWithinWatermark(["event_id"]))]:
        query = (df.coalesce(1).writeStream.format("parquet").outputMode("append")
                 .queryName(label + "_" + name)
                 .partitionBy("ingest_date")
                 .option("path", str(lake / "bronze" / name))
                 .option("checkpointLocation", str(checkpoints / name))
                 .trigger(availableNow=True).start())
        query.awaitTermination()
        progress[name] = list(query.recentProgress)
    return progress


def flags(*conditions):
    return F.filter(F.array(*[F.when(F.coalesce(c, F.lit(False)), F.lit(label))
                              for label, c in conditions]), lambda x: x.isNotNull())


def conform(spark, lake, evidence, backfill=False):
    customers = spark.read.parquet(str(lake / "bronze/customers_orgs"))
    customers = (customers.withColumn("quality_flags", flags(("NPS_OUT_OF_RANGE", ~F.col("nps_score").between(-100, 100))))
                 .withColumn("nps_score", F.when(F.col("nps_score").between(-100, 100), F.col("nps_score"))))
    for c in ["industry", "hq_region", "plan_tier"]:
        customers = customers.withColumn(c, F.lower(F.trim(F.col(c))))
    write_snapshot(customers, lake / "silver/customers_orgs", ["snapshot_date"])
    dim = customers.select("org_id", "industry", "plan_tier", F.col("hq_region").alias("org_hq_region"),
                           F.lit(True).alias("known_org"))
    resources = spark.read.parquet(str(lake / "bronze/resources")).select(
        "resource_id", F.col("org_id").alias("resource_org_id"),
        F.lower(F.trim("service")).alias("resource_service"),
        F.lower(F.trim("region")).alias("resource_region"))
    stream = spark.read.parquet(str(lake / "bronze/usage_events"))
    audit = spark.read.parquet(str(lake / "bronze/usage_audit"))
    # Full-history reconciliation is an explicit batch path, never a new stream checkpoint.
    source = stream.unionByName(valid_identity(audit)) if backfill else stream
    w = Window.partitionBy("event_id").orderBy("event_ts", "source_file", "_raw_payload")
    source = source.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    e = source.join(F.broadcast(dim), "org_id", "left").join(F.broadcast(resources), "resource_id", "left")
    unit_ok = ((F.col("metric") == "requests") & (F.col("unit") == "count")) | \
              ((F.col("metric") == "cpu_hours") & (F.col("unit") == "hours")) | \
              ((F.col("metric") == "storage_gb_hours") & (F.col("unit") == "gb_hours"))
    e = e.withColumn("quality_flags", flags(
        ("COST_BELOW_MIN", F.col("cost_usd_increment") < F.lit(Decimal("-0.01"))),
        ("COST_NULL_OR_INVALID", F.col("cost_usd_increment").isNull()),
        ("VALUE_WITHOUT_UNIT", F.col("value_raw").isNotNull() & F.col("unit").isNull()),
        ("VALUE_CAST_FAILED", F.col("value_raw").isNotNull() & F.col("value").isNull()),
        ("VALUE_NEGATIVE", F.col("value") < 0),
        ("UNIT_MISMATCH", F.col("unit").isNotNull() & ~unit_ok),
        ("UNKNOWN_ORG", F.col("known_org").isNull()),
        ("RESOURCE_MISMATCH", F.col("resource_id").isNull() | F.col("resource_org_id").isNull() |
         (F.col("org_id") != F.col("resource_org_id")) | (F.col("service") != F.col("resource_service")) |
         (F.col("region") != F.col("resource_region"))),
        ("SERVICE_INVALID", F.col("service").isNull() | ~F.col("service").isin(SERVICES)),
        ("SCHEMA_INVALID", F.col("schema_version").isNull() | ~F.col("schema_version").isin(1, 2)),
        ("CARBON_INVALID", F.col("carbon_kg_raw").isNotNull() &
         (F.col("carbon_kg").isNull() | (F.col("carbon_kg") < 0) | (F.col("schema_version") != 2))),
        ("TOKENS_INVALID", F.col("genai_tokens_raw").isNotNull() &
         (F.col("genai_tokens").isNull() | (F.col("genai_tokens") < 0) |
          (F.col("service") != "genai") | (F.col("schema_version") != 2)))
    ))
    blocked = ["UNKNOWN_ORG", "RESOURCE_MISMATCH", "SERVICE_INVALID", "SCHEMA_INVALID"]
    e = (e.withColumn("event_eligible", F.size(F.array_intersect("quality_flags", F.array(*[F.lit(x) for x in blocked]))) == 0)
         .withColumn("cost_eligible", F.when(F.col("cost_usd_increment") >= F.lit(Decimal("-0.01")), F.col("cost_usd_increment")))
         .withColumn("usage_value", F.when(unit_ok & (F.col("value") >= 0), F.col("value")))
         .withColumn("carbon_kg", F.when((F.col("schema_version") == 2) & (F.col("carbon_kg") >= 0), F.col("carbon_kg")))
         .withColumn("genai_tokens", F.when((F.col("schema_version") == 2) & (F.col("service") == "genai") &
                                           (F.col("genai_tokens") >= 0), F.col("genai_tokens"))))
    e = e.cache()
    e.count()
    incident = e.filter(F.size("quality_flags") > 0).select("event_id", "event_date", "source_file", "source_sha256", "_raw_payload", "quality_flags")
    bad = audit.filter(F.col("event_id").isNull() | F.col("event_ts").isNull() | F.col("_corrupt_record").isNotNull()).select(
        "event_id", "event_date", "source_file", "source_sha256", "_raw_payload",
        flags(("EVENT_ID_NULL", F.col("event_id").isNull()), ("TIMESTAMP_INVALID", F.col("event_ts").isNull()),
              ("JSON_INVALID", F.col("_corrupt_record").isNotNull())).alias("quality_flags"))
    duplicates = audit.groupBy("event_id").count().filter(F.col("event_id").isNotNull() & (F.col("count") > 1))
    duplicate_sample = (audit.join(duplicates.select("event_id"), "event_id").dropDuplicates(["event_id"])
                        .select("event_id", "event_date", "source_file", "source_sha256", "_raw_payload",
                                F.array(F.lit("DUPLICATE_EVENT_ID")).alias("quality_flags")))
    late = (valid_identity(audit).join(stream.select("event_id").distinct(), "event_id", "left_anti")
            .select("event_id", "event_date", "source_file", "source_sha256", "_raw_payload",
                    F.array(F.lit("STREAM_NOT_ACCEPTED_REQUIRES_BACKFILL")).alias("quality_flags")))
    quarantine = incident.unionByName(bad).unionByName(duplicate_sample).unionByName(late).withColumn("ingest_date", F.current_date()).cache()
    write_snapshot(quarantine, lake / "quarantine/usage_events", ["ingest_date"])
    write_snapshot(customers.filter(F.size("quality_flags") > 0).select("org_id", "nps_score_raw", "source_file", "quality_flags", "snapshot_date"),
                   lake / "quarantine/customers_orgs", ["snapshot_date"])
    write_snapshot(e.drop("known_org", "resource_org_id", "resource_service", "resource_region"), lake / "silver/usage_events", ["event_date"])
    save_json(evidence / "quarantine_samples.json", [json.loads(x) for x in quarantine.limit(12).toJSON().collect()])
    stats = {"events": e.count(), "eligible_events": e.filter("event_eligible").count(),
             "quarantine_incident_records": quarantine.count(),
             "duplicate_event_ids": duplicates.count(), "stream_not_accepted": late.count(),
             "rules": {r["rule"]: r["count"] for r in quarantine.select(F.explode("quality_flags").alias("rule")).groupBy("rule").count().collect()},
             "customer_nps_out_of_range": customers.filter(F.size("quality_flags") > 0).count()}
    e.unpersist()
    quarantine.unpersist()
    return stats


def build_gold(spark, lake, evidence):
    events = spark.read.parquet(str(lake / "silver/usage_events")).filter("event_eligible")
    aggs = [F.count("*").alias("event_count"),
            F.sum("cost_usd_increment").alias("observed_daily_cost_usd"),
            F.sum("cost_eligible").alias("daily_cost_usd"),
            F.count("cost_eligible").alias("eligible_cost_observations"),
            F.sum(F.when(F.col("cost_eligible").isNull(), 1).otherwise(0)).alias("excluded_cost_events"),
            F.sum("carbon_kg").alias("carbon_kg"), F.count("carbon_kg").alias("carbon_observations"),
            F.sum("genai_tokens").alias("genai_tokens"), F.count("genai_tokens").alias("genai_token_observations"),
            F.sum(F.when(F.col("schema_version") == 2, 1).otherwise(0)).alias("v2_event_count"),
            F.sum(F.when((F.col("schema_version") == 2) & (F.col("service") == "genai"), 1).otherwise(0)).alias("genai_v2_event_count"),
            F.sum(F.when(F.size("quality_flags") > 0, 1).otherwise(0)).alias("quality_incident_events")]
    for metric in ["requests", "cpu_hours", "storage_gb_hours"]:
        aggs += [F.sum(F.when(F.col("metric") == metric, F.col("usage_value"))).alias(metric),
                 F.count(F.when((F.col("metric") == metric) & F.col("usage_value").isNotNull(), 1)).alias(metric + "_observations"),
                 F.sum(F.when(F.col("metric") == metric, 1).otherwise(0)).alias(metric + "_events")]
    g = events.groupBy("org_id", "service", F.col("event_date").alias("usage_date"), "industry", "plan_tier").agg(*aggs)
    median = g.groupBy("service").agg(F.percentile_approx("daily_cost_usd", 0.5, 10000).cast("double").alias("service_median"))
    g = g.join(median, "service").withColumn("abs_dev", F.abs(F.col("daily_cost_usd").cast("double") - F.col("service_median")))
    mad = g.groupBy("service").agg(F.percentile_approx("abs_dev", 0.5, 10000).alias("service_mad"))
    g = (g.join(mad, "service")
         .withColumn("anomaly_score", F.when(F.col("service_mad") > 0,
                     F.lit(0.67448975) * (F.col("daily_cost_usd").cast("double") - F.col("service_median")) / F.col("service_mad")))
         .withColumn("cost_anomaly", F.coalesce(F.col("anomaly_score") > 3.5, F.lit(False)))
         .withColumn("usage_month", F.date_format("usage_date", "yyyy-MM"))
         .withColumn("requests_coverage", F.when(F.col("requests_events") > 0, F.col("requests_observations") / F.col("requests_events")))
         .withColumn("carbon_coverage", F.when(F.col("v2_event_count") > 0, F.col("carbon_observations") / F.col("v2_event_count")))
         .withColumn("genai_tokens_coverage", F.when(F.col("genai_v2_event_count") > 0, F.col("genai_token_observations") / F.col("genai_v2_event_count")))
         .drop("abs_dev").cache())
    count = g.count()
    assert g.select("org_id", "service", "usage_date").distinct().count() == count
    write_snapshot(g, lake / "gold/org_daily_usage_by_service", ["usage_month"])
    totals = g.agg(F.sum("observed_daily_cost_usd").alias("observed_cost_usd"),
                   F.sum("daily_cost_usd").alias("eligible_cost_usd"), F.sum("requests").alias("requests"),
                   F.sum("genai_tokens").alias("genai_tokens"), F.sum("carbon_kg").alias("carbon_kg"),
                   F.sum("event_count").alias("event_count")).first().asDict()
    stats = {"rows": count, "totals": totals, "daily_anomaly_flags": g.filter("cost_anomaly").count(),
             "mad_by_service": [r.asDict() for r in g.select("service", "service_median", "service_mad").distinct().orderBy("service").collect()]}
    save_json(evidence / "gold_samples.json", [r.asDict() for r in g.orderBy(F.desc("daily_cost_usd")).limit(10).collect()])
    save_json(evidence / "analytics.json", stats)
    g.unpersist()
    return stats


def business_digest(spark, lake):
    df = spark.read.parquet(str(lake / "gold/org_daily_usage_by_service"))
    rows = df.select(*sorted(df.columns)).orderBy("org_id", "service", "usage_date").toJSON().collect()
    return {"rows": len(rows), "sha256": hashlib.sha256("\n".join(rows).encode()).hexdigest()}


def verify_landing(manifest):
    for item in manifest["files"]:
        assert hashlib.sha256((LANDING / item["path"]).read_bytes()).hexdigest() == item["sha256"], item["path"]


def run(root, serve=True, backfill=False):
    import fcntl
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    lock = (root / "_writer.lock").open("w")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    start = time.monotonic()
    evidence, lake = root / "evidence", root / "datalake"
    evidence.mkdir(exist_ok=True)
    from prepare_landing import prepare
    prepare(ROOT / "data/source/cloud_provider_challenge_dataset_v1.zip", ROOT / "data/raw")
    manifest = prepare_replay(root / "replay")
    save_json(evidence / "landing_manifest.json", manifest)
    spark = spark_session()
    try:
        batch = ingest_batch(spark, lake)
        stream = run_stream(spark, root / "replay", lake, root / "checkpoints", "main")
        if sum(p.get("numInputRows", 0) for p in stream["usage_events"]) > 0:
            save_json(evidence / "stream_progress_initial.json", stream)
        save_json(evidence / "stream_progress.json", stream)
        quality = conform(spark, lake, evidence, backfill)
        gold = build_gold(spark, lake, evidence)
        assert gold["totals"]["event_count"] == quality["eligible_events"]
        gold_digest = business_digest(spark, lake)
        if serve:
            from serving import publish_and_verify
            serving = publish_and_verify(spark, lake, evidence)
        else:
            serving = {"status": "explicitly_skipped"}
        verify_landing(manifest)
        files = [{"path": str(p.relative_to(root)), "bytes": p.stat().st_size}
                 for p in lake.rglob("*.parquet")]
        save_json(evidence / "parquet_files.json", files)
        summary = {"executed_at_utc": datetime.now(timezone.utc).isoformat(),
                   "spark": spark.version, "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                   "runtime_seconds": round(time.monotonic() - start, 2), "batch": batch,
                   "audit_count": spark.read.parquet(str(lake / "bronze/usage_audit")).count(),
                   "bronze_count": spark.read.parquet(str(lake / "bronze/usage_events")).count(),
                   "silver_quality": quality, "gold": gold, "gold_digest": gold_digest, "serving": serving,
                   "landing_unchanged": True, "parquet_file_count": len(files),
                   "parquet_bytes": sum(x["bytes"] for x in files)}
        previous = evidence / "summary.json"
        if previous.exists():
            old = json.loads(previous.read_text())
            same = old["gold_digest"] == gold_digest
            save_json(evidence / "rerun_idempotency.json", {"before": old["gold_digest"], "after": gold_digest,
                       "equal": same, "bronze_before": old["bronze_count"], "bronze_after": summary["bronze_count"],
                       "new_input_rows": sum(p.get("numInputRows", 0) for p in stream["usage_events"])})
            assert same, "Identical inputs produced different Gold values"
        save_json(previous, summary)
        if not (evidence / "summary_initial.json").exists():
            save_json(evidence / "summary_initial.json", summary)
        print(json.dumps(summary, default=str, ensure_ascii=False, indent=2))
        return summary
    finally:
        spark.stop()
        lock.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", default=str(ROOT / "run"))
    parser.add_argument("--skip-serving", action="store_true", help="Development only; not a complete submission")
    parser.add_argument("--backfill", action="store_true", help="Recover retained late events from the audit Bronze")
    args = parser.parse_args()
    run(args.run_dir, not args.skip_serving, args.backfill)
