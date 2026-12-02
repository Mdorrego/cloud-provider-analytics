"""Real CQL serving; absolute upserts, two bounded queries, readback and retry test."""
import hashlib
import json
import os
import re
from datetime import date
from decimal import Decimal

from cassandra import ConsistencyLevel
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import dict_factory

COLUMNS = {
    "org_id": "text", "service": "text", "usage_month": "text", "usage_date": "date",
    "industry": "text", "plan_tier": "text", "event_count": "bigint",
    "observed_daily_cost_usd": "decimal", "daily_cost_usd": "decimal",
    "eligible_cost_observations": "bigint", "excluded_cost_events": "bigint",
    "requests": "decimal", "requests_observations": "bigint", "requests_events": "bigint",
    "cpu_hours": "decimal", "cpu_hours_observations": "bigint", "cpu_hours_events": "bigint",
    "storage_gb_hours": "decimal", "storage_gb_hours_observations": "bigint", "storage_gb_hours_events": "bigint",
    "carbon_kg": "decimal", "carbon_observations": "bigint", "carbon_coverage": "double",
    "genai_tokens": "bigint", "genai_token_observations": "bigint", "genai_tokens_coverage": "double",
    "v2_event_count": "bigint", "genai_v2_event_count": "bigint", "quality_incident_events": "bigint",
    "requests_coverage": "double", "service_median": "double", "service_mad": "double",
    "anomaly_score": "double", "cost_anomaly": "boolean",
}


def connect():
    keyspace = os.getenv("CASSANDRA_KEYSPACE", "cloud_provider")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", keyspace):
        raise ValueError("Invalid keyspace identifier")
    astra = bool(os.getenv("ASTRA_SCB"))
    dc = os.getenv("CASSANDRA_DC", "datacenter1")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", dc):
        raise ValueError("Invalid datacenter identifier")
    if astra:
        cluster = Cluster(cloud={"secure_connect_bundle": os.environ["ASTRA_SCB"]},
                          auth_provider=PlainTextAuthProvider("token", os.environ["ASTRA_TOKEN"]))
    else:
        cluster = Cluster([os.getenv("CASSANDRA_HOST", "127.0.0.1")],
                          port=int(os.getenv("CASSANDRA_PORT", "9042")), protocol_version=4,
                          load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=dc)))
    session = cluster.connect()
    session.default_consistency_level = ConsistencyLevel.LOCAL_QUORUM if astra else ConsistencyLevel.LOCAL_ONE
    session.default_timeout = 60
    if not astra:
        session.execute(f"CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = {{'class':'NetworkTopologyStrategy','{dc}':1}}")
    session.set_keyspace(keyspace)
    session.row_factory = dict_factory
    return cluster, session, astra


def normalized(row):
    out = {}
    for col, dtype in COLUMNS.items():
        value = row[col]
        if value is None:
            out[col] = None
        elif dtype == "decimal":
            out[col] = str(Decimal(value).normalize())
        elif dtype == "date":
            out[col] = str(value)
        else:
            out[col] = value
    return out


def digest(rows):
    rows = sorted((normalized(r) for r in rows), key=lambda r: (r["org_id"], r["service"], r["usage_date"]))
    encoded = json.dumps(rows, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return {"rows": len(rows), "sha256": hashlib.sha256(encoded.encode()).hexdigest()}


def publish_and_verify(spark, lake, evidence):
    from pipeline import ROOT, save_json
    cluster, session, astra = connect()
    try:
        table = "org_daily_usage_by_service"
        ddl = (f"CREATE TABLE IF NOT EXISTS {table} (" + ", ".join(f"{k} {v}" for k, v in COLUMNS.items()) +
               ", PRIMARY KEY ((org_id, service, usage_month), usage_date)) WITH CLUSTERING ORDER BY (usage_date DESC)")
        session.execute(ddl)
        statement = session.prepare(f"INSERT INTO {table} ({', '.join(COLUMNS)}) VALUES ({', '.join('?' for _ in COLUMNS)})")
        statement.is_idempotent = True
        df = spark.read.parquet(str(lake / "gold" / table)).select(*COLUMNS)
        expected_rows = [r.asDict() for r in df.toLocalIterator()]
        # Bounded in this demo (11k rows). A larger mart must use executors/foreachPartition.
        args = [[r[c] for c in COLUMNS] for r in expected_rows]
        count_before = session.execute(f"SELECT COUNT(*) AS n FROM {table}").one()["n"]
        outcomes = execute_concurrent_with_args(session, statement, args, concurrency=32, raise_on_first_error=True)
        assert all(ok for ok, _ in outcomes)
        first = digest(session.execute(f"SELECT {', '.join(COLUMNS)} FROM {table}"))
        expected = digest(expected_rows)
        assert first == expected, f"CQL readback differs from Gold: {first} != {expected}"
        # Repeat every insert as if the application retried after a commit ambiguity.
        outcomes = execute_concurrent_with_args(session, statement, args, concurrency=32, raise_on_first_error=True)
        assert all(ok for ok, _ in outcomes)
        second = digest(session.execute(f"SELECT {', '.join(COLUMNS)} FROM {table}"))
        assert first == second
        compute_org = min(r["org_id"] for r in expected_rows if r["service"] == "compute" and r["usage_month"] == "2025-08")
        genai_org = min(r["org_id"] for r in expected_rows if r["service"] == "genai" and r["usage_month"] == "2025-08")
        queries = [
            f"SELECT usage_date, daily_cost_usd, observed_daily_cost_usd, requests, requests_coverage, cost_anomaly FROM {table} "
            f"WHERE org_id = '{compute_org}' AND service = 'compute' AND usage_month = '2025-08' "
            "AND usage_date >= '2025-08-01' AND usage_date <= '2025-08-07'",
            f"SELECT usage_date, genai_tokens, genai_tokens_coverage, carbon_kg, carbon_coverage FROM {table} "
            f"WHERE org_id = '{genai_org}' AND service = 'genai' AND usage_month = '2025-08' LIMIT 7"
        ]
        results = [{"query": q + ";", "rows": list(session.execute(q))} for q in queries]
        assert all(result["rows"] for result in results)
        version = session.execute("SELECT release_version, cluster_name FROM system.local").one()
        data = {"backend": "Astra_CQL" if astra else "Apache_Cassandra_local",
                "server": version, "keyspace": session.keyspace, "table": table,
                "consistency": "LOCAL_QUORUM" if astra else "LOCAL_ONE", "replication_factor": "managed" if astra else 1,
                "before": count_before, "expected": expected, "after_load": first,
                "after_retry": second, "idempotent": first == second, "queries": results}
        save_json(evidence / "cassandra_results.json", data)
        save_json(evidence / "serving_idempotency.json", {k: data[k] for k in ["before", "after_load", "after_retry", "idempotent"]})
        lines = ["CQL EXECUTED ON A REAL CASSANDRA SERVER", json.dumps(version), ""]
        for result in results:
            lines += [result["query"], json.dumps(result["rows"], default=str, indent=2), ""]
        (evidence / "cql_results.txt").write_text("\n".join(lines))
        (ROOT / "infra/schema.cql").write_text(
            "-- Local demo only. Astra: create the keyspace in its portal.\n"
            "CREATE KEYSPACE IF NOT EXISTS cloud_provider WITH replication = {'class':'NetworkTopologyStrategy','datacenter1':1};\n"
            "USE cloud_provider;\n" + ddl + ";\n")
        (ROOT / "infra/queries.cql").write_text(";\n\n".join(queries) + ";\n")
        return {k: data[k] for k in ["backend", "server", "keyspace", "expected", "after_retry", "idempotent"]}
    finally:
        cluster.shutdown()
