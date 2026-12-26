"""Live end-to-end CDC -> Iceberg Bronze/Silver -> dbt Gold -> Reconciliation tests.

Zero mocking: runs directly against live PostgreSQL, Kafka (KRaft), Debezium,
MinIO/Silo, Iceberg REST Catalog, PySpark Structured Streaming, and dbt-duckdb.
"""

from __future__ import annotations

from decimal import Decimal

from tests.conftest import (
    CONNECTOR_NAME,
    DEBEZIUM_URL,
    ICEBERG_REST_URL,
    compose_exec,
    fetch_pg_snapshot,
    query_gold_duckdb,
    query_iceberg_table_via_duckdb,
    refresh_gold_layer,
    run_reconciliation_gate,
    wait_for_pipeline_parity,
)

EXPECTED_DLQ_ERROR_CODES = frozenset(
    {
        "MALFORMED_JSON",
        "MISSING_REQUIRED_FIELD",
        "INVALID_DECIMAL",
        "INVALID_AMOUNT",
        "INVALID_TIMESTAMP",
    }
)

GOLD_DECIMAL_COLUMNS = (
    ("dim_account", "credit_limit"),
    ("fct_transactions", "amount"),
    ("fct_transactions", "fee_amount"),
    ("fct_transactions", "net_amount"),
    ("fct_ledger_summary", "total_debit"),
    ("fct_ledger_summary", "total_credit"),
    ("fct_ledger_summary", "net_ledger_delta"),
    ("fct_fraud_alerts", "window_total_amount"),
    ("fct_fraud_alerts", "max_single_amount"),
)


def test_infrastructure_and_debezium_healthy(ensure_stack_healthy, pg_conn) -> None:
    """Confirm all 7 active services are healthy, WAL is logical, and Debezium is RUNNING."""
    import requests

    assert set(ensure_stack_healthy.keys()) == {
        "postgres",
        "kafka",
        "debezium",
        "minio",
        "iceberg-rest",
        "spark-streaming",
        "analytics",
    }

    with pg_conn.cursor() as cur:
        cur.execute("SHOW wal_level;")
        assert cur.fetchone()[0] == "logical"

    dbz = requests.get(f"{DEBEZIUM_URL}/connectors/{CONNECTOR_NAME}/status", timeout=10)
    assert dbz.status_code == 200, dbz.text
    status_json = dbz.json()
    assert status_json["connector"]["state"] == "RUNNING", status_json
    assert status_json["tasks"][0]["state"] == "RUNNING", status_json

    ns_resp = requests.get(f"{ICEBERG_REST_URL}/v1/namespaces", timeout=10)
    assert ns_resp.status_code == 200, ns_resp.text
    namespaces = {tuple(x) for x in ns_resp.json().get("namespaces", [])}
    assert ("bronze",) in namespaces and ("silver",) in namespaces, namespaces


def test_bronze_and_silver_iceberg_integrity(ensure_stack_healthy, pg_conn) -> None:
    """Verify Bronze DLQ resilience and exact Silver Iceberg parity with PostgreSQL."""
    parity = wait_for_pipeline_parity(pg_conn, expected_dlq_min=5, timeout=120)
    pg = fetch_pg_snapshot(pg_conn)
    assert pg.txns_count >= 51, f"Expected seeded pipeline baseline >= 51 txns, got {pg.txns_count}"
    assert pg.ledger_imbalance == Decimal("0.0000"), pg

    # Bronze raw: zero duplicate raw_event_id
    raw_stats = query_iceberg_table_via_duckdb(
        "bronze",
        "transactions_raw",
        "SELECT COUNT(*) AS cnt, COUNT(DISTINCT raw_event_id) AS distinct_cnt FROM {tbl}",
    )[0]
    assert int(raw_stats["cnt"]) == int(raw_stats["distinct_cnt"])
    assert int(raw_stats["cnt"]) > pg.txns_count  # Includes duplicates & poison pills

    # Bronze DLQ: zero duplicate dlq_id, all 5 archetypes represented
    dlq_stats = query_iceberg_table_via_duckdb(
        "bronze",
        "transactions_dlq",
        "SELECT COUNT(*) AS cnt, COUNT(DISTINCT dlq_id) AS distinct_cnt FROM {tbl}",
    )[0]
    assert int(dlq_stats["cnt"]) == int(dlq_stats["distinct_cnt"])
    assert int(dlq_stats["cnt"]) >= 5

    dlq_codes_rows = query_iceberg_table_via_duckdb(
        "bronze",
        "transactions_dlq",
        "SELECT error_code, COUNT(*) AS cnt FROM {tbl} GROUP BY error_code",
    )
    dlq_codes = {r["error_code"]: int(r["cnt"]) for r in dlq_codes_rows}
    assert EXPECTED_DLQ_ERROR_CODES.issubset(dlq_codes.keys()), dlq_codes

    # Silver transactions: zero duplicates, exact DECIMAL(18, 4) match to Postgres
    slv_txn_stats = query_iceberg_table_via_duckdb(
        "silver",
        "transactions",
        """
        SELECT
            COUNT(*) AS cnt,
            COUNT(DISTINCT transaction_id) AS distinct_cnt,
            CAST(SUM(amount) AS DECIMAL(18, 4)) AS sum_amt,
            CAST(SUM(fee_amount) AS DECIMAL(18, 4)) AS sum_fee
        FROM {tbl}
        """,
    )[0]
    assert int(slv_txn_stats["cnt"]) == int(slv_txn_stats["distinct_cnt"]) == pg.txns_count
    assert Decimal(slv_txn_stats["sum_amt"]) == pg.txns_amount
    assert Decimal(slv_txn_stats["sum_fee"]) == pg.txns_fee

    # Silver ledger: zero duplicates, exact double-entry balance 0.0000
    slv_ledger_stats = query_iceberg_table_via_duckdb(
        "silver",
        "ledger_entries",
        """
        SELECT
            COUNT(*) AS cnt,
            COUNT(DISTINCT ledger_entry_id) AS distinct_cnt,
            CAST(COALESCE(SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END), 0) AS DECIMAL(18, 4)) AS net_bal
        FROM {tbl}
        """,
    )[0]
    assert int(slv_ledger_stats["cnt"]) == int(slv_ledger_stats["distinct_cnt"]) == pg.ledger_count
    assert Decimal(slv_ledger_stats["net_bal"]) == Decimal("0.0000")

    # Fraud alerts: at least one CRITICAL HIGH_VELOCITY_AND_SPIKE alert present
    alerts = query_iceberg_table_via_duckdb(
        "silver",
        "fraud_alerts",
        """
        SELECT COUNT(*) AS cnt
        FROM {tbl}
        WHERE alert_type = 'HIGH_VELOCITY_AND_SPIKE'
          AND severity = 'CRITICAL'
        """,
    )[0]
    assert int(alerts["cnt"]) >= 1, f"Expected >= 1 CRITICAL fraud alert, got {alerts}"

    print(f"[E2E Iceberg Parity] {parity} dlq_by_code={dlq_codes}")


def test_gold_star_schema_dbt_and_reconciliation(ensure_stack_healthy, pg_conn) -> None:
    """Refresh Iceberg REST views, run dbt run/test, audit DECIMAL(18,4), and verify zero variance."""
    wait_for_pipeline_parity(pg_conn, expected_dlq_min=5, timeout=120)
    pg = fetch_pg_snapshot(pg_conn)

    resolve_report = refresh_gold_layer()
    assert len(resolve_report["tables"]) == 6
    assert resolve_report["tables"]["silver_transactions"]["row_count"] == pg.txns_count

    # Verify exact DECIMAL(18,4) column types across all Gold monetary columns
    for tbl, col in GOLD_DECIMAL_COLUMNS:
        rows = query_gold_duckdb(
            f"""
            SELECT data_type
            FROM information_schema.columns
            WHERE table_schema = 'gold'
              AND table_name = '{tbl}'
              AND column_name = '{col}'
            """
        )
        assert len(rows) == 1 and rows[0]["data_type"] == "DECIMAL(18,4)", (tbl, col, rows)

    # Verify Gold transaction uniqueness, exact net_amount, and fraud flags
    gold_txn = query_gold_duckdb(
        """
        SELECT
            COUNT(*) AS cnt,
            COUNT(DISTINCT transaction_id) AS distinct_cnt,
            CAST(SUM(amount) AS DECIMAL(18, 4)) AS sum_amt,
            CAST(SUM(fee_amount) AS DECIMAL(18, 4)) AS sum_fee,
            SUM(CASE WHEN net_amount <> amount - fee_amount THEN 1 ELSE 0 END) AS net_mismatch,
            SUM(CASE WHEN is_fraud_flagged THEN 1 ELSE 0 END) AS flagged_cnt
        FROM gold.fct_transactions
        """
    )[0]
    assert int(gold_txn["cnt"]) == int(gold_txn["distinct_cnt"]) == pg.txns_count
    assert Decimal(gold_txn["sum_amt"]) == pg.txns_amount
    assert Decimal(gold_txn["sum_fee"]) == pg.txns_fee
    assert int(gold_txn["net_mismatch"]) == 0
    assert int(gold_txn["flagged_cnt"]) >= 6

    # Verify automated Financial Reconciliation Gate exits 0 with 0.0000 variance
    rc, report = run_reconciliation_gate()
    assert rc == 0, f"reconcile.py failed (rc={rc}): {report}"
    assert report["status"] == "PASS", report
    assert report["tolerance"] == "0.0000", report
    assert report["checks"]["transaction_count_parity"]["diff"] == 0
    assert report["checks"]["gross_amount_parity"]["diff"] == "0.0000"
    assert report["checks"]["fee_amount_parity"]["diff"] == "0.0000"
    assert report["checks"]["currency_status_breakdown"]["discrepancies"] == []
    assert report["checks"]["double_entry_ledger_balance"]["pg_ledger_imbalance"] == "0.0000"
    assert report["checks"]["double_entry_ledger_balance"]["gold_ledger_imbalance"] == "0.0000"

    # Confirm spark-streaming stayed healthy with zero unscheduled crashes
    spark_health = compose_exec("spark-streaming", ["true"], check=False).returncode
    assert spark_health == 0
    print(f"[E2E Gold Reconciliation] PASS count={pg.txns_count} amt={pg.txns_amount:.4f} fee={pg.txns_fee:.4f}")
