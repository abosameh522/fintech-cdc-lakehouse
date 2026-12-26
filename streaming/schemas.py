"""Explicit PySpark StructType schemas for Debezium JSON CDC envelopes.

All monetary and timestamp fields inside Debezium `after` payloads are parsed
as STRING first so malformed decimals, negative amounts, and invalid timestamps
can be deterministically classified and routed to `bronze.transactions_dlq`
without silent coercion or streaming crashes.
"""

from __future__ import annotations

from pyspark.sql.types import LongType, StringType, StructField, StructType


def _debezium_envelope_schema(after_fields: list[StructField]) -> StructType:
    after_schema = StructType(after_fields)
    return StructType(
        [
            StructField("before", after_schema, nullable=True),
            StructField("after", after_schema, nullable=True),
            StructField("op", StringType(), nullable=True),
            StructField("ts_ms", LongType(), nullable=True),
        ]
    )


ACCOUNTS_ENVELOPE_SCHEMA = _debezium_envelope_schema(
    [
        StructField("account_id", StringType(), nullable=True),
        StructField("customer_id", StringType(), nullable=True),
        StructField("account_number", StringType(), nullable=True),
        StructField("account_type", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("status", StringType(), nullable=True),
        StructField("credit_limit", StringType(), nullable=True),
        StructField("created_at", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
    ]
)

MERCHANTS_ENVELOPE_SCHEMA = _debezium_envelope_schema(
    [
        StructField("merchant_id", StringType(), nullable=True),
        StructField("merchant_name", StringType(), nullable=True),
        StructField("mcc_code", StringType(), nullable=True),
        StructField("country_code", StringType(), nullable=True),
        StructField("risk_tier", StringType(), nullable=True),
        StructField("created_at", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
    ]
)

TRANSACTIONS_ENVELOPE_SCHEMA = _debezium_envelope_schema(
    [
        StructField("transaction_id", StringType(), nullable=True),
        StructField("account_id", StringType(), nullable=True),
        StructField("merchant_id", StringType(), nullable=True),
        StructField("transaction_type", StringType(), nullable=True),
        StructField("status", StringType(), nullable=True),
        StructField("amount", StringType(), nullable=True),
        StructField("fee_amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("event_time", StringType(), nullable=True),
        StructField("created_at", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
    ]
)

LEDGER_ENTRIES_ENVELOPE_SCHEMA = _debezium_envelope_schema(
    [
        StructField("ledger_entry_id", StringType(), nullable=True),
        StructField("transaction_id", StringType(), nullable=True),
        StructField("account_id", StringType(), nullable=True),
        StructField("entry_type", StringType(), nullable=True),
        StructField("amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("event_time", StringType(), nullable=True),
        StructField("created_at", StringType(), nullable=True),
    ]
)
