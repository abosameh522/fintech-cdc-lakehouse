"""Shared fixtures and live Docker/DB/Lakehouse helpers for the pytest suite.

Note: Unit tests (`test_unit_transformations.py`) import zero third-party runtime
packages beyond pytest and Python stdlib so they can run offline anywhere.
All live imports (`psycopg2`, `kafka`, `requests`) stay lazy inside fixtures/helpers.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

import pytest

from producer.config import ProducerConfig

REPO_ROOT = Path(__file__).resolve().parent.parent

CONTAINER_NAMES: dict[str, str] = {
    "postgres": "fintech-postgres",
    "kafka": "fintech-kafka",
    "debezium": "fintech-debezium",
    "minio": "fintech-minio",
    "iceberg-rest": "fintech-iceberg-rest",
    "spark-streaming": "fintech-spark-streaming",
    "analytics": "fintech-analytics",
}

DEBEZIUM_URL = os.getenv("DEBEZIUM_URL", "http://localhost:8083").rstrip("/")
ICEBERG_REST_URL = os.getenv("ICEBERG_REST_URL", "http://localhost:8181").rstrip("/")
SPARK_UI_URL = os.getenv("SPARK_UI_URL", "http://localhost:4040").rstrip("/")
CONNECTOR_NAME = os.getenv("DEBEZIUM_CONNECTOR_NAME", "fintech-postgres-connector")
DUCKDB_PATH = os.getenv("DUCKDB_PATH", "/app/data/fintech_gold.duckdb")


@dataclass(frozen=True)
class PgSnapshot:
    accounts_count: int
    merchants_count: int
    txns_count: int
    txns_amount: Decimal
    txns_fee: Decimal
    ledger_count: int
    ledger_imbalance: Decimal
    txn_ids: frozenset[str]


def get_host_producer_config() -> ProducerConfig:
    """Build ProducerConfig targeting host-exposed Docker Compose ports."""
    return ProducerConfig(
        pg_host=os.getenv("PG_HOST", "localhost"),
        pg_port=int(os.getenv("PG_PORT", "5432")),
        pg_user=os.getenv("PG_USER", "fintech"),
        pg_password=os.getenv("PG_PASSWORD", "fintech_secret"),
        pg_db=os.getenv("PG_DB", "fintech_oltp"),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        txn_topic=os.getenv("TXN_TOPIC", "fintech.public.transactions"),
    )


def run_cmd(
    args: list[str],
    *,
    check: bool = True,
    timeout: int = 180,
    cwd: Path = REPO_ROOT,
) -> subprocess.CompletedProcess[str]:
    """Run a subprocess command cleanly with contextual failure diagnostics."""
    proc = subprocess.run(
        args,
        cwd=str(cwd),
        text=True,
        capture_output=True,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise AssertionError(
            f"Command failed (exit={proc.returncode}): {' '.join(args)}\n"
            f"--- STDOUT ---\n{proc.stdout[-2000:]}\n"
            f"--- STDERR ---\n{proc.stderr[-2000:]}"
        )
    return proc


def compose_exec(
    service: str,
    cmd_args: list[str],
    *,
    check: bool = True,
    timeout: int = 180,
) -> subprocess.CompletedProcess[str]:
    """Execute a command inside a running docker compose service without TTY."""
    return run_cmd(
        ["docker", "compose", "exec", "-T", service, *cmd_args],
        check=check,
        timeout=timeout,
    )


def get_container_state(container_name: str) -> dict[str, Any]:
    """Inspect a Docker container and return normalized runtime & health fields."""
    proc = run_cmd(
        ["docker", "inspect", container_name],
        check=True,
        timeout=30,
    )
    info = json.loads(proc.stdout)[0]
    state = info.get("State") or {}
    health = state.get("Health") or {}
    return {
        "name": container_name,
        "status": state.get("Status"),
        "running": bool(state.get("Running")),
        "exit_code": state.get("ExitCode"),
        "oom_killed": bool(state.get("OOMKilled")),
        "restart_count": int(info.get("RestartCount", 0)),
        "health": health.get("Status"),
    }


def wait_until(
    predicate: Callable[[], tuple[bool, Any]],
    *,
    description: str,
    timeout: int = 180,
    interval: float = 3.0,
) -> Any:
    """Poll `predicate()` until it returns `(True, value)` or raise AssertionError."""
    deadline = time.monotonic() + timeout
    last_detail: Any = None
    last_err: Exception | None = None
    attempt = 0
    while time.monotonic() < deadline:
        attempt += 1
        try:
            ok, detail = predicate()
            last_detail = detail
            last_err = None
            if ok:
                return detail
        except Exception as exc:  # pragma: no cover - live polling retry path
            last_err = exc
        time.sleep(interval)

    err_part = f" last_error={last_err!r}" if last_err is not None else ""
    raise AssertionError(
        f"Timed out after {timeout}s ({attempt} attempts) waiting for: {description}. "
        f"last_detail={last_detail!r}{err_part}"
    )


def kill_container_sigkill(container_name: str) -> dict[str, Any]:
    """Send a REAL SIGKILL to a live container (simulating abrupt OOM / node crash)."""
    run_cmd(["docker", "kill", "-s", "SIGKILL", container_name], check=True, timeout=30)

    def _is_dead() -> tuple[bool, dict[str, Any]]:
        st = get_container_state(container_name)
        return (not st["running"], st)

    state = wait_until(
        _is_dead,
        description=f"{container_name} stopped after SIGKILL",
        timeout=30,
        interval=1.0,
    )
    assert state["exit_code"] == 137, f"Expected exit code 137 (SIGKILL), got {state}"
    return state


def restart_spark_streaming(timeout: int = 180) -> dict[str, Any]:
    """Restart spark-streaming WITHOUT wiping checkpoints and wait until healthy."""
    import requests

    run_cmd(["docker", "compose", "up", "-d", "spark-streaming"], check=True, timeout=60)

    def _is_healthy() -> tuple[bool, dict[str, Any]]:
        st = get_container_state(CONTAINER_NAMES["spark-streaming"])
        if st["health"] != "healthy" or not st["running"]:
            return False, st
        resp = requests.get(f"{SPARK_UI_URL}/api/v1/applications", timeout=5)
        if resp.status_code != 200:
            return False, {"state": st, "spark_ui_status": resp.status_code}
        apps = resp.json()
        return (len(apps) >= 1, {"state": st, "apps": apps})

    return wait_until(
        _is_healthy,
        description="fintech-spark-streaming healthy with active Spark UI",
        timeout=timeout,
        interval=3.0,
    )


def list_spark_checkpoint_offsets(query_dir: str) -> list[int]:
    """Return sorted integer batch IDs present in a Spark query's offsets directory."""
    proc = compose_exec(
        "spark-streaming",
        ["ls", "-1", f"/opt/spark/checkpoints/{query_dir}/offsets"],
        check=True,
        timeout=30,
    )
    offsets: list[int] = []
    for line in proc.stdout.splitlines():
        name = line.strip()
        if name.isdigit():
            offsets.append(int(name))
    return sorted(offsets)


def get_kafka_topic_total_offsets(topic: str) -> int:
    """Return total end offset sum across all partitions of a Kafka topic."""
    proc = compose_exec(
        "kafka",
        [
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--topic",
            topic,
            "--time",
            "-1",
        ],
        check=True,
        timeout=30,
    )
    total = 0
    for line in proc.stdout.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            total += int(parts[2])
    return total


def fetch_pg_snapshot(pg_conn: Any) -> PgSnapshot:
    """Capture exact counts, Decimal(18,4) sums, ledger balance, and txn IDs from Postgres."""
    with pg_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM public.accounts;")
        accounts_count = int(cur.fetchone()[0])

        cur.execute("SELECT COUNT(*) FROM public.merchants;")
        merchants_count = int(cur.fetchone()[0])

        cur.execute(
            """
            SELECT
                COUNT(*),
                COALESCE(SUM(amount), 0)::NUMERIC(18, 4),
                COALESCE(SUM(fee_amount), 0)::NUMERIC(18, 4)
            FROM public.transactions;
            """
        )
        txns_count, txns_amount, txns_fee = cur.fetchone()

        cur.execute(
            """
            SELECT
                COUNT(*),
                COALESCE(
                    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END),
                    0
                )::NUMERIC(18, 4)
            FROM public.ledger_entries;
            """
        )
        ledger_count, ledger_imbalance = cur.fetchone()

        cur.execute("SELECT transaction_id FROM public.transactions;")
        txn_ids = frozenset(str(r[0]) for r in cur.fetchall())

    return PgSnapshot(
        accounts_count=accounts_count,
        merchants_count=merchants_count,
        txns_count=int(txns_count),
        txns_amount=Decimal(str(txns_amount)).quantize(Decimal("0.0001")),
        txns_fee=Decimal(str(txns_fee)).quantize(Decimal("0.0001")),
        ledger_count=int(ledger_count),
        ledger_imbalance=Decimal(str(ledger_imbalance)).quantize(Decimal("0.0001")),
        txn_ids=txn_ids,
    )


def _run_analytics_json_script(script: str, *, timeout: int = 120) -> Any:
    """Run a Python snippet inside `fintech-analytics` and parse its JSON stdout."""
    proc = compose_exec(
        "analytics",
        ["python3", "-c", script],
        check=True,
        timeout=timeout,
    )
    output = proc.stdout.strip()
    if not output:
        raise AssertionError("Analytics helper script produced empty stdout")
    return json.loads(output.splitlines()[-1])


def query_iceberg_table_via_duckdb(
    namespace: str,
    table: str,
    sql_template: str,
    *,
    timeout: int = 60,
) -> list[dict[str, Any]]:
    """Query a live Iceberg table atomically via REST catalog + in-memory DuckDB.

    Uses `{tbl}` placeholder inside `sql_template`, replaced with
    `iceberg_scan('<exact_metadata_location>')` (no `allow_moved_paths` in DuckDB 1.2.2).
    """
    payload_json = json.dumps(
        {
            "namespace": namespace,
            "table": table,
            "sql_template": sql_template,
        }
    )
    script = f"""
import json
from decimal import Decimal
import duckdb
from analytics.resolve_iceberg_views import build_s3_secret_sql, fetch_metadata_location, load_config

params = json.loads({payload_json!r})
cfg = load_config()
meta_loc = fetch_metadata_location(cfg, params["namespace"], params["table"])
escaped = meta_loc.replace("'", "''")
scan_expr = f"iceberg_scan('{{escaped}}')"
query = params["sql_template"].format(tbl=scan_expr)

con = duckdb.connect(":memory:")
try:
    con.execute("SET memory_limit = '256MB';")
    con.execute("SET threads = 1;")
    con.execute("LOAD httpfs;")
    con.execute("LOAD avro;")
    con.execute("LOAD iceberg;")
    con.execute(build_s3_secret_sql(cfg))
    cur = con.execute(query)
    cols = [d[0] for d in cur.description]
    rows = []
    for row in cur.fetchall():
        obj = {{}}
        for k, v in zip(cols, row):
            if isinstance(v, Decimal):
                obj[k] = f"{{v:.4f}}"
            elif hasattr(v, "isoformat"):
                obj[k] = v.isoformat()
            else:
                obj[k] = v
        rows.append(obj)
finally:
    con.close()
print(json.dumps(rows))
"""
    return _run_analytics_json_script(script, timeout=timeout)


def query_gold_duckdb(sql: str, *, timeout: int = 60) -> list[dict[str, Any]]:
    """Run a read-only SQL query against `/app/data/fintech_gold.duckdb` inside analytics."""
    payload_json = json.dumps({"sql": sql, "path": DUCKDB_PATH})
    script = f"""
import json
from decimal import Decimal
import duckdb

params = json.loads({payload_json!r})
con = duckdb.connect(params["path"], read_only=True)
try:
    cur = con.execute(params["sql"])
    cols = [d[0] for d in cur.description]
    rows = []
    for row in cur.fetchall():
        obj = {{}}
        for k, v in zip(cols, row):
            if isinstance(v, Decimal):
                obj[k] = f"{{v:.4f}}"
            elif hasattr(v, "isoformat"):
                obj[k] = v.isoformat()
            else:
                obj[k] = v
        rows.append(obj)
finally:
    con.close()
print(json.dumps(rows))
"""
    return _run_analytics_json_script(script, timeout=timeout)


def refresh_gold_layer(*, timeout: int = 180) -> dict[str, Any]:
    """Resolve latest Iceberg REST snapshots into DuckDB and execute dbt run + dbt test."""
    resolve_proc = compose_exec(
        "analytics",
        ["python3", "/app/analytics/resolve_iceberg_views.py"],
        check=True,
        timeout=timeout,
    )
    resolve_report = json.loads(resolve_proc.stdout)

    compose_exec(
        "analytics",
        [
            "dbt",
            "run",
            "--project-dir",
            "/app/analytics/dbt_fintech",
            "--profiles-dir",
            "/app/analytics/dbt_fintech",
        ],
        check=True,
        timeout=timeout,
    )
    compose_exec(
        "analytics",
        [
            "dbt",
            "test",
            "--project-dir",
            "/app/analytics/dbt_fintech",
            "--profiles-dir",
            "/app/analytics/dbt_fintech",
        ],
        check=True,
        timeout=timeout,
    )
    return resolve_report


def run_reconciliation_gate(*, timeout: int = 60) -> tuple[int, dict[str, Any]]:
    """Run `analytics/reconcile.py` inside `fintech-analytics` and parse its JSON report."""
    proc = compose_exec(
        "analytics",
        ["python3", "/app/analytics/reconcile.py"],
        check=False,
        timeout=timeout,
    )
    if not proc.stdout.strip():
        raise AssertionError(
            f"reconcile.py returned exit={proc.returncode} with empty stdout.\n"
            f"STDERR:\n{proc.stderr}"
        )
    return proc.returncode, json.loads(proc.stdout)


def wait_for_pipeline_parity(
    pg_conn: Any,
    *,
    expected_raw_min: int | None = None,
    expected_dlq_min: int | None = None,
    expected_burst_accounts: list[str] | None = None,
    timeout: int = 180,
    interval: float = 3.0,
) -> dict[str, Any]:
    """Wait until Iceberg Bronze/Silver tables fully catch up with PostgreSQL & Kafka chaos."""

    def _check() -> tuple[bool, dict[str, Any]]:
        pg = fetch_pg_snapshot(pg_conn)
        slv_accts = int(
            query_iceberg_table_via_duckdb("silver", "accounts", "SELECT COUNT(*) AS c FROM {tbl}")[0]["c"]
        )
        slv_merch = int(
            query_iceberg_table_via_duckdb("silver", "merchants", "SELECT COUNT(*) AS c FROM {tbl}")[0]["c"]
        )
        txn_row = query_iceberg_table_via_duckdb(
            "silver",
            "transactions",
            """
            SELECT
                COUNT(*) AS c,
                CAST(COALESCE(SUM(amount), 0) AS DECIMAL(18, 4)) AS amt,
                CAST(COALESCE(SUM(fee_amount), 0) AS DECIMAL(18, 4)) AS fee
            FROM {tbl}
            """,
        )[0]
        slv_txns = int(txn_row["c"])
        slv_amt = Decimal(txn_row["amt"])
        slv_fee = Decimal(txn_row["fee"])
        slv_ledger = int(
            query_iceberg_table_via_duckdb("silver", "ledger_entries", "SELECT COUNT(*) AS c FROM {tbl}")[0]["c"]
        )
        dlq_cnt = int(
            query_iceberg_table_via_duckdb("bronze", "transactions_dlq", "SELECT COUNT(*) AS c FROM {tbl}")[0]["c"]
        )
        raw_cnt = int(
            query_iceberg_table_via_duckdb("bronze", "transactions_raw", "SELECT COUNT(*) AS c FROM {tbl}")[0]["c"]
        )

        missing_burst_alerts: list[str] = []
        if expected_burst_accounts:
            alert_rows = query_iceberg_table_via_duckdb(
                "silver",
                "fraud_alerts",
                """
                SELECT account_id, alert_type, severity
                FROM {tbl}
                WHERE alert_type = 'HIGH_VELOCITY_AND_SPIKE'
                  AND severity = 'CRITICAL'
                """,
            )
            critical_accts = {r["account_id"] for r in alert_rows}
            missing_burst_alerts = [a for a in expected_burst_accounts if a not in critical_accts]

        status = {
            "pg_accounts": pg.accounts_count,
            "slv_accounts": slv_accts,
            "pg_merchants": pg.merchants_count,
            "slv_merchants": slv_merch,
            "pg_txns": pg.txns_count,
            "slv_txns": slv_txns,
            "pg_amt": f"{pg.txns_amount:.4f}",
            "slv_amt": f"{slv_amt:.4f}",
            "pg_fee": f"{pg.txns_fee:.4f}",
            "slv_fee": f"{slv_fee:.4f}",
            "pg_ledger": pg.ledger_count,
            "slv_ledger": slv_ledger,
            "bronze_raw": raw_cnt,
            "bronze_dlq": dlq_cnt,
            "missing_burst_alerts": missing_burst_alerts,
        }
        ready = (
            slv_accts == pg.accounts_count
            and slv_merch == pg.merchants_count
            and slv_txns == pg.txns_count
            and slv_amt == pg.txns_amount
            and slv_fee == pg.txns_fee
            and slv_ledger == pg.ledger_count
            and (expected_raw_min is None or raw_cnt >= expected_raw_min)
            and (expected_dlq_min is None or dlq_cnt >= expected_dlq_min)
            and not missing_burst_alerts
        )
        return ready, status

    return wait_until(
        _check,
        description="Iceberg Bronze/Silver full parity with PostgreSQL and chaos backlog",
        timeout=timeout,
        interval=interval,
    )


@pytest.fixture(scope="session")
def producer_config() -> ProducerConfig:
    return get_host_producer_config()


@pytest.fixture(scope="session")
def ensure_stack_healthy() -> dict[str, dict[str, Any]]:
    """Fail fast if any required Docker Compose service is not healthy."""
    states: dict[str, dict[str, Any]] = {}
    for svc, cname in CONTAINER_NAMES.items():
        st = get_container_state(cname)
        assert st["running"], f"Service {svc} ({cname}) is not running: {st}"
        assert st["health"] == "healthy", f"Service {svc} ({cname}) is not healthy: {st}"
        states[svc] = st
    return states


@pytest.fixture()
def pg_conn(producer_config: ProducerConfig):
    """Provide a live PostgreSQL connection closed cleanly after the test."""
    import psycopg2

    conn = psycopg2.connect(**producer_config.pg_connect_kwargs())
    conn.autocommit = True
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture()
def kafka_producer(producer_config: ProducerConfig):
    """Provide a live KafkaProducer targeting host-exposed Kafka (KRaft)."""
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=producer_config.kafka_bootstrap_servers.split(","),
        acks="all",
        retries=5,
        linger_ms=10,
    )
    try:
        yield producer
    finally:
        producer.flush(timeout=30)
        producer.close()
