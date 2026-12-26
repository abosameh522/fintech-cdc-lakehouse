"""Idempotent Iceberg v2 DDL statements for Bronze and Silver Lakehouse tables."""

from __future__ import annotations

from typing import Any

from streaming.config import StreamingConfig

ICEBERG_TABLE_PROPERTIES = """TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)"""


def build_ddl_statements(cfg: StreamingConfig) -> list[str]:
    """Return ordered, idempotent CREATE NAMESPACE / CREATE TABLE statements."""
    cat = cfg.iceberg_catalog_name
    return [
        f"CREATE NAMESPACE IF NOT EXISTS {cat}.{cfg.bronze_namespace}",
        f"CREATE NAMESPACE IF NOT EXISTS {cat}.{cfg.silver_namespace}",
        # Bronze: raw Kafka CDC + chaos events
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.bronze_transactions_raw_table} (
            raw_event_id     STRING      NOT NULL,
            kafka_topic      STRING      NOT NULL,
            kafka_partition  INT         NOT NULL,
            kafka_offset     BIGINT      NOT NULL,
            kafka_timestamp  TIMESTAMP,
            cdc_op           STRING,
            cdc_ts_ms        BIGINT,
            raw_value        STRING,
            ingested_at      TIMESTAMP   NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(ingested_at))
        {ICEBERG_TABLE_PROPERTIES}
        """.strip(),
        # Bronze: Dead Letter Queue (malformed JSON & domain validation failures)
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.bronze_transactions_dlq_table} (
            dlq_id           STRING      NOT NULL,
            kafka_topic      STRING      NOT NULL,
            kafka_partition  INT         NOT NULL,
            kafka_offset     BIGINT      NOT NULL,
            kafka_timestamp  TIMESTAMP,
            raw_payload      STRING,
            error_code       STRING      NOT NULL,
            error_message    STRING      NOT NULL,
            ingested_at      TIMESTAMP   NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(ingested_at))
        {ICEBERG_TABLE_PROPERTIES}
        """.strip(),
        # Silver: Accounts
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.silver_accounts_table} (
            account_id       STRING          NOT NULL,
            customer_id      STRING          NOT NULL,
            account_number   STRING          NOT NULL,
            account_type     STRING          NOT NULL,
            currency         STRING          NOT NULL,
            status           STRING          NOT NULL,
            credit_limit     DECIMAL(18, 4)  NOT NULL,
            created_at       TIMESTAMP       NOT NULL,
            updated_at       TIMESTAMP       NOT NULL,
            cdc_op           STRING          NOT NULL,
            cdc_ts_ms        BIGINT,
            processed_at     TIMESTAMP       NOT NULL
        )
        USING iceberg
        {ICEBERG_TABLE_PROPERTIES}
        """.strip(),
        # Silver: Merchants
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.silver_merchants_table} (
            merchant_id      STRING      NOT NULL,
            merchant_name    STRING      NOT NULL,
            mcc_code         STRING      NOT NULL,
            country_code     STRING      NOT NULL,
            risk_tier        STRING      NOT NULL,
            created_at       TIMESTAMP   NOT NULL,
            updated_at       TIMESTAMP   NOT NULL,
            cdc_op           STRING      NOT NULL,
            cdc_ts_ms        BIGINT,
            processed_at     TIMESTAMP   NOT NULL
        )
        USING iceberg
        {ICEBERG_TABLE_PROPERTIES}
        """.strip(),
        # Silver: Deduplicated Transactions (exact DECIMAL(18,4))
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.silver_transactions_table} (
            transaction_id    STRING          NOT NULL,
            account_id        STRING          NOT NULL,
            merchant_id       STRING          NOT NULL,
            transaction_type  STRING          NOT NULL,
            status            STRING          NOT NULL,
            amount            DECIMAL(18, 4)  NOT NULL,
            fee_amount        DECIMAL(18, 4)  NOT NULL,
            currency          STRING          NOT NULL,
            event_time        TIMESTAMP       NOT NULL,
            created_at        TIMESTAMP       NOT NULL,
            updated_at        TIMESTAMP       NOT NULL,
            cdc_op            STRING          NOT NULL,
            cdc_ts_ms         BIGINT,
            processed_at      TIMESTAMP       NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(event_time))
        {ICEBERG_TABLE_PROPERTIES}
        """.strip(),
        # Silver: Deduplicated Double-Entry Ledger Entries
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.silver_ledger_entries_table} (
            ledger_entry_id   STRING          NOT NULL,
            transaction_id    STRING          NOT NULL,
            account_id        STRING          NOT NULL,
            entry_type        STRING          NOT NULL,
            amount            DECIMAL(18, 4)  NOT NULL,
            currency          STRING          NOT NULL,
            event_time        TIMESTAMP       NOT NULL,
            created_at        TIMESTAMP       NOT NULL,
            cdc_op            STRING          NOT NULL,
            processed_at      TIMESTAMP       NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(event_time))
        {ICEBERG_TABLE_PROPERTIES}
        """.strip(),
        # Silver: Real-Time Fraud Velocity & Amount Spike Alerts (5m window / 1m slide)
        f"""
        CREATE TABLE IF NOT EXISTS {cfg.silver_fraud_alerts_table} (
            alert_id             STRING          NOT NULL,
            account_id           STRING          NOT NULL,
            window_start         TIMESTAMP       NOT NULL,
            window_end           TIMESTAMP       NOT NULL,
            txn_count            BIGINT          NOT NULL,
            window_total_amount  DECIMAL(18, 4)  NOT NULL,
            max_single_amount    DECIMAL(18, 4)  NOT NULL,
            alert_type           STRING          NOT NULL,
            severity             STRING          NOT NULL,
            detected_at          TIMESTAMP       NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(window_start))
        {ICEBERG_TABLE_PROPERTIES}
        """.strip(),
    ]


def ensure_iceberg_tables(spark: Any, cfg: StreamingConfig) -> None:
    """Create Bronze/Silver namespaces and all 7 Iceberg v2 tables if missing."""
    for ddl in build_ddl_statements(cfg):
        spark.sql(ddl)
