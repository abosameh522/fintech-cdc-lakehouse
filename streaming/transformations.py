"""Pure validation/classification logic and PySpark transformation builders.

All monetary rules, regex patterns, error codes, and fraud thresholds live here
as a single source of truth shared between offline unit tests and the live
PySpark Structured Streaming job.

Important: Top-level imports are strictly Python stdlib (no `pyspark` import at
module load time) so fast offline unit tests can run without a JVM.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

# Exact decimal validation regex for DECIMAL(18, 4): up to 14 integer digits,
# optional fractional part with 1 to 4 decimal digits (no scientific notation,
# no whitespace, no silent rounding beyond scale 4).
DECIMAL_PATTERN_STR = r"^-?[0-9]{1,14}(\.[0-9]{1,4})?$"
DECIMAL_RE = re.compile(DECIMAL_PATTERN_STR)

ZERO_MONEY = Decimal("0.0000")

# Error codes matching docs/architecture.md Section 5.2
ERR_MALFORMED_JSON = "MALFORMED_JSON"
ERR_MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
ERR_INVALID_DECIMAL = "INVALID_DECIMAL"
ERR_INVALID_AMOUNT = "INVALID_AMOUNT"
ERR_INVALID_TIMESTAMP = "INVALID_TIMESTAMP"

REQUIRED_TXN_FIELDS: tuple[str, ...] = (
    "transaction_id",
    "account_id",
    "merchant_id",
    "transaction_type",
    "status",
    "currency",
    "amount",
    "fee_amount",
    "event_time",
)

# Fraud velocity & amount spike rules matching docs/architecture.md Section 5.3
FRAUD_VELOCITY_TXN_THRESHOLD = 5
FRAUD_WINDOW_TOTAL_THRESHOLD = Decimal("5000.0000")
FRAUD_SINGLE_SPIKE_THRESHOLD = Decimal("3000.0000")

ALERT_HIGH_VELOCITY = "HIGH_VELOCITY"
ALERT_AMOUNT_SPIKE = "AMOUNT_SPIKE"
ALERT_HIGH_VELOCITY_AND_SPIKE = "HIGH_VELOCITY_AND_SPIKE"

SEVERITY_MEDIUM = "MEDIUM"
SEVERITY_HIGH = "HIGH"
SEVERITY_CRITICAL = "CRITICAL"


def compute_deterministic_id(topic: str, partition: int, offset: int) -> str:
    """Compute SHA-256 deterministic ID matching Spark sha2(concat_ws('|', ...), 256)."""
    raw = f"{topic}|{partition}|{offset}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_alert_id(account_id: str, window_start: str, window_end: str) -> str:
    """Compute SHA-256 deterministic fraud alert ID for (account, window_start, window_end)."""
    raw = f"{account_id}|{window_start}|{window_end}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def parse_decimal_exact(raw: Any) -> Decimal | None:
    """Parse an exact DECIMAL(18, 4) string without float coercion.

    Returns None for floats, booleans, non-matching formats, NaN/Inf, or overflow.
    """
    if isinstance(raw, (float, bool)) or raw is None:
        return None
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if not DECIMAL_RE.match(cleaned):
        return None
    try:
        dec = Decimal(cleaned)
    except InvalidOperation:
        return None
    if not dec.is_finite():
        return None
    return dec.quantize(Decimal("0.0001"))


def parse_iso_timestamp(raw: Any) -> datetime | None:
    """Parse an ISO-8601 UTC timestamp string (supporting trailing 'Z')."""
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    normalized = cleaned[:-1] + "+00:00" if cleaned.endswith("Z") else cleaned
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        return None


def classify_fraud_alert(
    txn_count: int,
    window_total_amount: Decimal,
    max_single_amount: Decimal,
) -> tuple[str | None, str | None]:
    """Return (alert_type, severity) for a sliding window, or (None, None)."""
    is_velocity = txn_count >= FRAUD_VELOCITY_TXN_THRESHOLD
    is_spike = (
        window_total_amount >= FRAUD_WINDOW_TOTAL_THRESHOLD
        or max_single_amount >= FRAUD_SINGLE_SPIKE_THRESHOLD
    )
    if is_velocity and is_spike:
        return ALERT_HIGH_VELOCITY_AND_SPIKE, SEVERITY_CRITICAL
    if is_spike:
        return ALERT_AMOUNT_SPIKE, SEVERITY_HIGH
    if is_velocity:
        return ALERT_HIGH_VELOCITY, SEVERITY_MEDIUM
    return None, None


def validate_transaction_payload(raw_value: str | None) -> dict[str, Any]:
    """Pure-Python reference parser & validator for raw Kafka transaction payloads.

    Returns a dict with either `error_code=None` and parsed fields, or an
    `error_code` and human-readable `error_message` for DLQ routing.
    """
    if raw_value is None or not raw_value.strip():
        return {
            "error_code": ERR_MALFORMED_JSON,
            "error_message": "Empty or null Kafka payload",
        }

    try:
        envelope = json.loads(raw_value)
    except json.JSONDecodeError as exc:
        return {
            "error_code": ERR_MALFORMED_JSON,
            "error_message": f"Invalid JSON syntax: {exc.msg}",
        }

    if not isinstance(envelope, dict):
        return {
            "error_code": ERR_MALFORMED_JSON,
            "error_message": "JSON payload must be an object",
        }

    after = envelope.get("after")
    if not isinstance(after, dict):
        return {
            "error_code": ERR_MISSING_REQUIRED_FIELD,
            "error_message": "Missing Debezium 'after' object",
        }

    for field_name in REQUIRED_TXN_FIELDS:
        val = after.get(field_name)
        if not isinstance(val, str) or not val.strip():
            return {
                "error_code": ERR_MISSING_REQUIRED_FIELD,
                "error_message": f"Missing or empty required field: {field_name}",
            }

    amount = parse_decimal_exact(after["amount"])
    if amount is None:
        return {
            "error_code": ERR_INVALID_DECIMAL,
            "error_message": f"Invalid DECIMAL(18,4) for amount: {after['amount']!r}",
        }

    fee_amount = parse_decimal_exact(after["fee_amount"])
    if fee_amount is None:
        return {
            "error_code": ERR_INVALID_DECIMAL,
            "error_message": f"Invalid DECIMAL(18,4) for fee_amount: {after['fee_amount']!r}",
        }

    if amount <= ZERO_MONEY:
        return {
            "error_code": ERR_INVALID_AMOUNT,
            "error_message": f"Transaction amount must be > 0, got {amount}",
        }

    if fee_amount < ZERO_MONEY:
        return {
            "error_code": ERR_INVALID_AMOUNT,
            "error_message": f"Transaction fee_amount must be >= 0, got {fee_amount}",
        }

    event_time = parse_iso_timestamp(after["event_time"])
    if event_time is None:
        return {
            "error_code": ERR_INVALID_TIMESTAMP,
            "error_message": f"Invalid ISO-8601 event_time: {after['event_time']!r}",
        }

    created_raw = after.get("created_at")
    if isinstance(created_raw, str) and created_raw.strip():
        created_at = parse_iso_timestamp(created_raw)
        if created_at is None:
            return {
                "error_code": ERR_INVALID_TIMESTAMP,
                "error_message": f"Invalid ISO-8601 created_at: {created_raw!r}",
            }
    else:
        created_at = event_time

    updated_raw = after.get("updated_at")
    if isinstance(updated_raw, str) and updated_raw.strip():
        updated_at = parse_iso_timestamp(updated_raw)
        if updated_at is None:
            return {
                "error_code": ERR_INVALID_TIMESTAMP,
                "error_message": f"Invalid ISO-8601 updated_at: {updated_raw!r}",
            }
    else:
        updated_at = event_time

    op_raw = envelope.get("op")
    cdc_op = op_raw.strip() if isinstance(op_raw, str) and op_raw.strip() else "c"
    ts_ms_raw = envelope.get("ts_ms")
    cdc_ts_ms = int(ts_ms_raw) if isinstance(ts_ms_raw, int) and not isinstance(ts_ms_raw, bool) else None

    return {
        "error_code": None,
        "error_message": None,
        "transaction_id": after["transaction_id"].strip(),
        "account_id": after["account_id"].strip(),
        "merchant_id": after["merchant_id"].strip(),
        "transaction_type": after["transaction_type"].strip(),
        "status": after["status"].strip(),
        "amount": amount,
        "fee_amount": fee_amount,
        "currency": after["currency"].strip(),
        "event_time": event_time,
        "created_at": created_at,
        "updated_at": updated_at,
        "cdc_op": cdc_op,
        "cdc_ts_ms": cdc_ts_ms,
    }


# -----------------------------------------------------------------------------
# PySpark SQL / DataFrame transformation builders (zero Python UDFs for speed
# and tight JVM-only memory footprint inside docker-compose mem_limit).
# -----------------------------------------------------------------------------

def _is_blank_col(col_expr: Any) -> Any:
    from pyspark.sql import functions as F

    return col_expr.isNull() | (F.trim(col_expr) == "")


def build_parsed_transactions_df(kafka_df: Any) -> Any:
    """Parse raw Kafka transaction messages and classify valid vs DLQ records."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    from streaming.schemas import TRANSACTIONS_ENVELOPE_SCHEMA

    parse_schema = StructType(
        list(TRANSACTIONS_ENVELOPE_SCHEMA.fields)
        + [StructField("_corrupt_record", StringType(), nullable=True)]
    )

    base_df = kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("bigint").alias("kafka_offset"),
        F.col("timestamp").cast("timestamp").alias("kafka_timestamp"),
        F.col("value").cast("string").alias("raw_value"),
    ).withColumn(
        "raw_event_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("kafka_topic"),
                F.col("kafka_partition").cast("string"),
                F.col("kafka_offset").cast("string"),
            ),
            256,
        ),
    ).withColumn(
        "parsed_env",
        F.from_json(
            F.col("raw_value"),
            parse_schema,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
        ),
    ).withColumn(
        "cdc_op",
        F.col("parsed_env.op"),
    ).withColumn(
        "cdc_ts_ms",
        F.col("parsed_env.ts_ms"),
    ).withColumn(
        "after",
        F.col("parsed_env.after"),
    )

    amount_str = F.trim(F.col("after.amount"))
    fee_str = F.trim(F.col("after.fee_amount"))
    event_time_str = F.trim(F.col("after.event_time"))
    created_at_str = F.trim(F.col("after.created_at"))
    updated_at_str = F.trim(F.col("after.updated_at"))

    amount_dec = F.when(
        amount_str.rlike(DECIMAL_PATTERN_STR),
        amount_str.cast("decimal(18, 4)"),
    ).otherwise(F.lit(None).cast("decimal(18, 4)"))

    fee_dec = F.when(
        fee_str.rlike(DECIMAL_PATTERN_STR),
        fee_str.cast("decimal(18, 4)"),
    ).otherwise(F.lit(None).cast("decimal(18, 4)"))

    event_time_ts = event_time_str.cast("timestamp")
    created_at_raw_ts = created_at_str.cast("timestamp")
    updated_at_raw_ts = updated_at_str.cast("timestamp")

    enriched_df = base_df.withColumn("_amount_dec", amount_dec) \
        .withColumn("_fee_dec", fee_dec) \
        .withColumn("_event_time_ts", event_time_ts) \
        .withColumn("_created_at_raw_ts", created_at_raw_ts) \
        .withColumn("_updated_at_raw_ts", updated_at_raw_ts)

    missing_required = (
        F.col("after").isNull()
        | _is_blank_col(F.col("after.transaction_id"))
        | _is_blank_col(F.col("after.account_id"))
        | _is_blank_col(F.col("after.merchant_id"))
        | _is_blank_col(F.col("after.transaction_type"))
        | _is_blank_col(F.col("after.status"))
        | _is_blank_col(F.col("after.currency"))
        | _is_blank_col(F.col("after.amount"))
        | _is_blank_col(F.col("after.fee_amount"))
        | _is_blank_col(F.col("after.event_time"))
    )

    is_malformed_json = (
        _is_blank_col(F.col("raw_value"))
        | F.col("parsed_env").isNull()
        | F.col("parsed_env._corrupt_record").isNotNull()
    )
    is_invalid_decimal = F.col("_amount_dec").isNull() | F.col("_fee_dec").isNull()
    is_invalid_amount = (F.col("_amount_dec") <= F.lit(0)) | (F.col("_fee_dec") < F.lit(0))
    is_invalid_timestamp = (
        F.col("_event_time_ts").isNull()
        | (~_is_blank_col(F.col("after.created_at")) & F.col("_created_at_raw_ts").isNull())
        | (~_is_blank_col(F.col("after.updated_at")) & F.col("_updated_at_raw_ts").isNull())
    )

    error_code_expr = (
        F.when(is_malformed_json, F.lit(ERR_MALFORMED_JSON))
        .when(missing_required, F.lit(ERR_MISSING_REQUIRED_FIELD))
        .when(is_invalid_decimal, F.lit(ERR_INVALID_DECIMAL))
        .when(is_invalid_amount, F.lit(ERR_INVALID_AMOUNT))
        .when(is_invalid_timestamp, F.lit(ERR_INVALID_TIMESTAMP))
        .otherwise(F.lit(None).cast("string"))
    )

    error_msg_expr = (
        F.when(is_malformed_json, F.lit("Payload is null, empty, or malformed JSON"))
        .when(F.col("after").isNull(), F.lit("Missing Debezium 'after' object"))
        .when(_is_blank_col(F.col("after.transaction_id")), F.lit("Missing required field: transaction_id"))
        .when(_is_blank_col(F.col("after.account_id")), F.lit("Missing required field: account_id"))
        .when(_is_blank_col(F.col("after.merchant_id")), F.lit("Missing required field: merchant_id"))
        .when(_is_blank_col(F.col("after.transaction_type")), F.lit("Missing required field: transaction_type"))
        .when(_is_blank_col(F.col("after.status")), F.lit("Missing required field: status"))
        .when(_is_blank_col(F.col("after.currency")), F.lit("Missing required field: currency"))
        .when(_is_blank_col(F.col("after.amount")), F.lit("Missing required field: amount"))
        .when(_is_blank_col(F.col("after.fee_amount")), F.lit("Missing required field: fee_amount"))
        .when(_is_blank_col(F.col("after.event_time")), F.lit("Missing required field: event_time"))
        .when(
            F.col("_amount_dec").isNull(),
            F.concat(F.lit("Invalid DECIMAL(18,4) for amount: "), F.coalesce(F.col("after.amount"), F.lit("NULL"))),
        )
        .when(
            F.col("_fee_dec").isNull(),
            F.concat(F.lit("Invalid DECIMAL(18,4) for fee_amount: "), F.coalesce(F.col("after.fee_amount"), F.lit("NULL"))),
        )
        .when(
            F.col("_amount_dec") <= F.lit(0),
            F.concat(F.lit("Transaction amount must be > 0, got: "), F.col("_amount_dec").cast("string")),
        )
        .when(
            F.col("_fee_dec") < F.lit(0),
            F.concat(F.lit("Transaction fee_amount must be >= 0, got: "), F.col("_fee_dec").cast("string")),
        )
        .when(
            F.col("_event_time_ts").isNull(),
            F.concat(F.lit("Invalid event_time timestamp: "), F.coalesce(F.col("after.event_time"), F.lit("NULL"))),
        )
        .when(
            ~_is_blank_col(F.col("after.created_at")) & F.col("_created_at_raw_ts").isNull(),
            F.concat(F.lit("Invalid created_at timestamp: "), F.coalesce(F.col("after.created_at"), F.lit("NULL"))),
        )
        .when(
            ~_is_blank_col(F.col("after.updated_at")) & F.col("_updated_at_raw_ts").isNull(),
            F.concat(F.lit("Invalid updated_at timestamp: "), F.coalesce(F.col("after.updated_at"), F.lit("NULL"))),
        )
        .otherwise(F.lit(None).cast("string"))
    )

    return enriched_df.select(
        F.col("raw_event_id"),
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
        F.col("raw_value"),
        F.col("cdc_op"),
        F.col("cdc_ts_ms"),
        error_code_expr.alias("error_code"),
        error_msg_expr.alias("error_message"),
        F.trim(F.col("after.transaction_id")).alias("transaction_id"),
        F.trim(F.col("after.account_id")).alias("account_id"),
        F.trim(F.col("after.merchant_id")).alias("merchant_id"),
        F.trim(F.col("after.transaction_type")).alias("transaction_type"),
        F.trim(F.col("after.status")).alias("status"),
        F.col("_amount_dec").alias("amount"),
        F.col("_fee_dec").alias("fee_amount"),
        F.trim(F.col("after.currency")).alias("currency"),
        F.col("_event_time_ts").alias("event_time"),
        F.coalesce(F.col("_created_at_raw_ts"), F.col("_event_time_ts")).alias("created_at"),
        F.coalesce(F.col("_updated_at_raw_ts"), F.col("_event_time_ts")).alias("updated_at"),
    )


def build_bronze_raw_df(parsed_df: Any) -> Any:
    """Project parsed Kafka records to lakehouse.bronze.transactions_raw schema."""
    from pyspark.sql import functions as F

    return (
        parsed_df.dropDuplicates(["raw_event_id"])
        .select(
            F.col("raw_event_id"),
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("kafka_timestamp"),
            F.col("cdc_op"),
            F.col("cdc_ts_ms"),
            F.col("raw_value"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


def build_bronze_dlq_df(parsed_df: Any) -> Any:
    """Filter invalid records and project to lakehouse.bronze.transactions_dlq schema."""
    from pyspark.sql import functions as F

    return (
        parsed_df.filter(F.col("error_code").isNotNull())
        .dropDuplicates(["raw_event_id"])
        .select(
            F.col("raw_event_id").alias("dlq_id"),
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("kafka_timestamp"),
            F.col("raw_value").alias("raw_payload"),
            F.col("error_code"),
            F.col("error_message"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


def build_valid_transactions_stream_df(parsed_df: Any) -> Any:
    """Filter valid parsed transactions for Silver streaming deduplication."""
    from pyspark.sql import functions as F

    return parsed_df.filter(F.col("error_code").isNull()).select(
        F.col("transaction_id"),
        F.col("account_id"),
        F.col("merchant_id"),
        F.col("transaction_type"),
        F.col("status"),
        F.col("amount").cast("decimal(18, 4)").alias("amount"),
        F.col("fee_amount").cast("decimal(18, 4)").alias("fee_amount"),
        F.col("currency"),
        F.col("event_time"),
        F.col("created_at"),
        F.col("updated_at"),
        F.coalesce(F.when(F.trim(F.col("cdc_op")) != "", F.trim(F.col("cdc_op"))), F.lit("c")).alias("cdc_op"),
        F.col("cdc_ts_ms"),
        F.col("kafka_offset"),
    )


def deduplicate_latest_batch(df: Any, key_col: str, order_cols: list[Any]) -> Any:
    """Keep the single latest row per primary key inside a micro-batch."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    win = Window.partitionBy(key_col).orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")


def build_fraud_alerts_df(silver_txns_df: Any, affected_bounds_df: Any) -> Any:
    """Evaluate 5-minute sliding window (1-minute slide) fraud rules over Silver txns.

    Only emits windows completely contained within each account's scanned
    `[min_ev, max_ev]` interval so partially-scanned boundary windows can never
    overwrite an already-complete alert row during incremental MERGE INTO.
    """
    from pyspark.sql import functions as F

    windowed = (
        silver_txns_df.join(affected_bounds_df, on="account_id", how="inner")
        .filter(
            (F.col("event_time") >= F.col("min_ev"))
            & (F.col("event_time") <= F.col("max_ev"))
        )
        .groupBy(
            F.col("account_id"),
            F.col("min_ev"),
            F.col("max_ev"),
            F.window(F.col("event_time"), "5 minutes", "1 minute").alias("w"),
        )
        .agg(
            F.count("*").cast("bigint").alias("txn_count"),
            F.sum(F.col("amount")).cast("decimal(18, 4)").alias("window_total_amount"),
            F.max(F.col("amount")).cast("decimal(18, 4)").alias("max_single_amount"),
        )
        .filter(
            (F.col("w.start") >= F.col("min_ev"))
            & (F.col("w.end") <= F.col("max_ev"))
        )
        .select(
            F.col("account_id"),
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            F.col("txn_count"),
            F.col("window_total_amount"),
            F.col("max_single_amount"),
        )
    )

    is_velocity = F.col("txn_count") >= F.lit(FRAUD_VELOCITY_TXN_THRESHOLD)
    is_spike = (
        (F.col("window_total_amount") >= F.lit(str(FRAUD_WINDOW_TOTAL_THRESHOLD)).cast("decimal(18, 4)"))
        | (F.col("max_single_amount") >= F.lit(str(FRAUD_SINGLE_SPIKE_THRESHOLD)).cast("decimal(18, 4)"))
    )

    return windowed.filter(is_velocity | is_spike).select(
        F.sha2(
            F.concat_ws(
                "|",
                F.col("account_id"),
                F.date_format(F.col("window_start"), "yyyy-MM-dd HH:mm:ss"),
                F.date_format(F.col("window_end"), "yyyy-MM-dd HH:mm:ss"),
            ),
            256,
        ).alias("alert_id"),
        F.col("account_id"),
        F.col("window_start"),
        F.col("window_end"),
        F.col("txn_count"),
        F.col("window_total_amount"),
        F.col("max_single_amount"),
        F.when(is_velocity & is_spike, F.lit(ALERT_HIGH_VELOCITY_AND_SPIKE))
        .when(is_spike, F.lit(ALERT_AMOUNT_SPIKE))
        .otherwise(F.lit(ALERT_HIGH_VELOCITY))
        .alias("alert_type"),
        F.when(is_velocity & is_spike, F.lit(SEVERITY_CRITICAL))
        .when(is_spike, F.lit(SEVERITY_HIGH))
        .otherwise(F.lit(SEVERITY_MEDIUM))
        .alias("severity"),
        F.current_timestamp().alias("detected_at"),
    )


def build_silver_accounts_df(kafka_df: Any) -> Any:
    """Parse Debezium accounts CDC topic into Silver accounts rows."""
    from pyspark.sql import functions as F

    from streaming.schemas import ACCOUNTS_ENVELOPE_SCHEMA

    parsed = kafka_df.select(
        F.col("offset").cast("bigint").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), ACCOUNTS_ENVELOPE_SCHEMA).alias("env"),
    ).filter(
        F.col("env.after").isNotNull()
        & ~_is_blank_col(F.col("env.after.account_id"))
        & (F.coalesce(F.col("env.op"), F.lit("c")) != "d")
    )

    credit_limit_str = F.trim(F.col("env.after.credit_limit"))
    credit_limit_dec = F.when(
        credit_limit_str.rlike(DECIMAL_PATTERN_STR),
        credit_limit_str.cast("decimal(18, 4)"),
    ).otherwise(F.lit(None).cast("decimal(18, 4)"))

    return parsed.select(
        F.trim(F.col("env.after.account_id")).alias("account_id"),
        F.trim(F.col("env.after.customer_id")).alias("customer_id"),
        F.trim(F.col("env.after.account_number")).alias("account_number"),
        F.trim(F.col("env.after.account_type")).alias("account_type"),
        F.trim(F.col("env.after.currency")).alias("currency"),
        F.trim(F.col("env.after.status")).alias("status"),
        credit_limit_dec.alias("credit_limit"),
        F.trim(F.col("env.after.created_at")).cast("timestamp").alias("created_at"),
        F.trim(F.col("env.after.updated_at")).cast("timestamp").alias("updated_at"),
        F.coalesce(F.when(F.trim(F.col("env.op")) != "", F.trim(F.col("env.op"))), F.lit("c")).alias("cdc_op"),
        F.col("env.ts_ms").alias("cdc_ts_ms"),
        F.col("kafka_offset"),
    ).filter(
        F.col("credit_limit").isNotNull()
        & F.col("created_at").isNotNull()
        & F.col("updated_at").isNotNull()
    )


def build_silver_merchants_df(kafka_df: Any) -> Any:
    """Parse Debezium merchants CDC topic into Silver merchants rows."""
    from pyspark.sql import functions as F

    from streaming.schemas import MERCHANTS_ENVELOPE_SCHEMA

    parsed = kafka_df.select(
        F.col("offset").cast("bigint").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), MERCHANTS_ENVELOPE_SCHEMA).alias("env"),
    ).filter(
        F.col("env.after").isNotNull()
        & ~_is_blank_col(F.col("env.after.merchant_id"))
        & (F.coalesce(F.col("env.op"), F.lit("c")) != "d")
    )

    return parsed.select(
        F.trim(F.col("env.after.merchant_id")).alias("merchant_id"),
        F.trim(F.col("env.after.merchant_name")).alias("merchant_name"),
        F.trim(F.col("env.after.mcc_code")).alias("mcc_code"),
        F.trim(F.col("env.after.country_code")).alias("country_code"),
        F.trim(F.col("env.after.risk_tier")).alias("risk_tier"),
        F.trim(F.col("env.after.created_at")).cast("timestamp").alias("created_at"),
        F.trim(F.col("env.after.updated_at")).cast("timestamp").alias("updated_at"),
        F.coalesce(F.when(F.trim(F.col("env.op")) != "", F.trim(F.col("env.op"))), F.lit("c")).alias("cdc_op"),
        F.col("env.ts_ms").alias("cdc_ts_ms"),
        F.col("kafka_offset"),
    ).filter(
        F.col("created_at").isNotNull()
        & F.col("updated_at").isNotNull()
    )


def build_silver_ledger_entries_df(kafka_df: Any) -> Any:
    """Parse Debezium ledger_entries CDC topic into Silver ledger rows."""
    from pyspark.sql import functions as F

    from streaming.schemas import LEDGER_ENTRIES_ENVELOPE_SCHEMA

    parsed = kafka_df.select(
        F.col("offset").cast("bigint").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), LEDGER_ENTRIES_ENVELOPE_SCHEMA).alias("env"),
    ).filter(
        F.col("env.after").isNotNull()
        & ~_is_blank_col(F.col("env.after.ledger_entry_id"))
        & (F.coalesce(F.col("env.op"), F.lit("c")) != "d")
    )

    amt_str = F.trim(F.col("env.after.amount"))
    amt_dec = F.when(
        amt_str.rlike(DECIMAL_PATTERN_STR),
        amt_str.cast("decimal(18, 4)"),
    ).otherwise(F.lit(None).cast("decimal(18, 4)"))

    return parsed.select(
        F.trim(F.col("env.after.ledger_entry_id")).alias("ledger_entry_id"),
        F.trim(F.col("env.after.transaction_id")).alias("transaction_id"),
        F.trim(F.col("env.after.account_id")).alias("account_id"),
        F.trim(F.col("env.after.entry_type")).alias("entry_type"),
        amt_dec.alias("amount"),
        F.trim(F.col("env.after.currency")).alias("currency"),
        F.trim(F.col("env.after.event_time")).cast("timestamp").alias("event_time"),
        F.trim(F.col("env.after.created_at")).cast("timestamp").alias("created_at"),
        F.coalesce(F.when(F.trim(F.col("env.op")) != "", F.trim(F.col("env.op"))), F.lit("c")).alias("cdc_op"),
        F.col("env.ts_ms").alias("cdc_ts_ms"),
        F.col("kafka_offset"),
    ).filter(
        F.col("amount").isNotNull()
        & (F.col("amount") > F.lit(0))
        & F.col("event_time").isNotNull()
        & F.col("created_at").isNotNull()
    )
