"""Main PySpark Structured Streaming job for the FinTech CDC Lakehouse.

Runs 5 concurrent streaming queries inside one SparkSession:
  1. transactions_bronze_dlq      -> lakehouse.bronze.transactions_raw + transactions_dlq
  2. transactions_silver_fraud    -> lakehouse.silver.transactions + fraud_alerts (5m/1m sliding window)
  3. accounts_silver              -> lakehouse.silver.accounts
  4. merchants_silver             -> lakehouse.silver.merchants
  5. ledger_entries_silver        -> lakehouse.silver.ledger_entries

Spark 3.5 design note:
  Instead of chaining two stateful streaming operators (`dropDuplicates` + windowed
  `groupBy`) in `update` mode, `transactions_silver_fraud` runs watermarked streaming
  deduplication in `append` mode and evaluates the 5-minute sliding window (1-minute
  slide) over affected accounts from `lakehouse.silver.transactions` inside the same
  `foreachBatch`, upserting alerts via idempotent Iceberg `MERGE INTO`.
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Any

from pyspark.sql import functions as F

from streaming.config import StreamingConfig, build_spark_session, load_config
from streaming.iceberg_ddl import ensure_iceberg_tables
from streaming.transformations import (
    build_bronze_dlq_df,
    build_bronze_raw_df,
    build_fraud_alerts_df,
    build_parsed_transactions_df,
    build_silver_accounts_df,
    build_silver_ledger_entries_df,
    build_silver_merchants_df,
    build_valid_transactions_stream_df,
    deduplicate_latest_batch,
)

LOGGER = logging.getLogger("streaming.cdc_lakehouse_job")

# Serialize Iceberg MERGE INTO commits across the 5 concurrent streaming queries
# inside this single-driver SparkSession to avoid concurrent metadata commit conflicts.
MERGE_LOCK = threading.Lock()


def _read_kafka_stream(spark: Any, cfg: StreamingConfig, topic: str) -> Any:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", str(cfg.max_offsets_per_trigger))
        .load()
    )


def _merge_bronze_and_dlq(cfg: StreamingConfig, batch_df: Any, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    batch_spark = batch_df.sparkSession
    persisted_df = batch_df.persist()
    try:
        raw_df = build_bronze_raw_df(persisted_df)
        dlq_df = build_bronze_dlq_df(persisted_df)

        with MERGE_LOCK:
            raw_view = f"tmp_bronze_raw_{batch_id}"
            raw_df.createOrReplaceTempView(raw_view)
            try:
                batch_spark.sql(
                    f"""
                    MERGE INTO {cfg.bronze_transactions_raw_table} t
                    USING {raw_view} s
                    ON t.raw_event_id = s.raw_event_id
                    WHEN NOT MATCHED THEN INSERT (
                        raw_event_id, kafka_topic, kafka_partition, kafka_offset,
                        kafka_timestamp, cdc_op, cdc_ts_ms, raw_value, ingested_at
                    ) VALUES (
                        s.raw_event_id, s.kafka_topic, s.kafka_partition, s.kafka_offset,
                        s.kafka_timestamp, s.cdc_op, s.cdc_ts_ms, s.raw_value, s.ingested_at
                    )
                    """
                )
            finally:
                batch_spark.catalog.dropTempView(raw_view)

            dlq_count = dlq_df.count()
            if dlq_count > 0:
                dlq_view = f"tmp_bronze_dlq_{batch_id}"
                dlq_df.createOrReplaceTempView(dlq_view)
                try:
                    batch_spark.sql(
                        f"""
                        MERGE INTO {cfg.bronze_transactions_dlq_table} t
                        USING {dlq_view} s
                        ON t.dlq_id = s.dlq_id
                        WHEN NOT MATCHED THEN INSERT (
                            dlq_id, kafka_topic, kafka_partition, kafka_offset,
                            kafka_timestamp, raw_payload, error_code, error_message, ingested_at
                        ) VALUES (
                            s.dlq_id, s.kafka_topic, s.kafka_partition, s.kafka_offset,
                            s.kafka_timestamp, s.raw_payload, s.error_code, s.error_message, s.ingested_at
                        )
                        """
                    )
                finally:
                    batch_spark.catalog.dropTempView(dlq_view)

        LOGGER.info(
            "query=transactions_bronze_dlq batch_id=%d dlq_routed=%d",
            batch_id,
            dlq_count,
        )
    finally:
        persisted_df.unpersist()


def _merge_silver_txns_and_fraud(cfg: StreamingConfig, batch_df: Any, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    batch_spark = batch_df.sparkSession
    deduped_df = (
        deduplicate_latest_batch(
            batch_df,
            key_col="transaction_id",
            order_cols=[
                F.col("cdc_ts_ms").desc_nulls_last(),
                F.col("updated_at").desc(),
                F.col("kafka_offset").desc(),
            ],
        )
        .drop("kafka_offset")
        .withColumn("processed_at", F.current_timestamp())
        .persist()
    )

    try:
        txn_count = deduped_df.count()
        if txn_count == 0:
            return

        alerts_count = 0
        with MERGE_LOCK:
            txns_view = f"tmp_silver_txns_{batch_id}"
            deduped_df.createOrReplaceTempView(txns_view)
            try:
                batch_spark.sql(
                    f"""
                    MERGE INTO {cfg.silver_transactions_table} t
                    USING {txns_view} s
                    ON t.transaction_id = s.transaction_id
                    WHEN MATCHED AND COALESCE(s.cdc_ts_ms, 0) > COALESCE(t.cdc_ts_ms, -1) THEN UPDATE SET
                        t.account_id = s.account_id,
                        t.merchant_id = s.merchant_id,
                        t.transaction_type = s.transaction_type,
                        t.status = s.status,
                        t.amount = s.amount,
                        t.fee_amount = s.fee_amount,
                        t.currency = s.currency,
                        t.event_time = s.event_time,
                        t.created_at = s.created_at,
                        t.updated_at = s.updated_at,
                        t.cdc_op = s.cdc_op,
                        t.cdc_ts_ms = s.cdc_ts_ms,
                        t.processed_at = s.processed_at
                    WHEN NOT MATCHED THEN INSERT (
                        transaction_id, account_id, merchant_id, transaction_type,
                        status, amount, fee_amount, currency, event_time,
                        created_at, updated_at, cdc_op, cdc_ts_ms, processed_at
                    ) VALUES (
                        s.transaction_id, s.account_id, s.merchant_id, s.transaction_type,
                        s.status, s.amount, s.fee_amount, s.currency, s.event_time,
                        s.created_at, s.updated_at, s.cdc_op, s.cdc_ts_ms, s.processed_at
                    )
                    """
                )
            finally:
                batch_spark.catalog.dropTempView(txns_view)

            # Evaluate 5-minute sliding window (1-minute slide) over affected accounts
            affected_bounds_df = deduped_df.groupBy("account_id").agg(
                (F.min("event_time") - F.expr("INTERVAL 5 MINUTES")).alias("min_ev"),
                (F.max("event_time") + F.expr("INTERVAL 5 MINUTES")).alias("max_ev"),
            )
            alerts_df = build_fraud_alerts_df(
                batch_spark.table(cfg.silver_transactions_table),
                affected_bounds_df,
            ).persist()
            try:
                alerts_count = alerts_df.count()
                if alerts_count > 0:
                    alerts_view = f"tmp_fraud_alerts_{batch_id}"
                    alerts_df.createOrReplaceTempView(alerts_view)
                    try:
                        batch_spark.sql(
                            f"""
                            MERGE INTO {cfg.silver_fraud_alerts_table} t
                            USING {alerts_view} s
                            ON t.alert_id = s.alert_id
                            WHEN MATCHED THEN UPDATE SET
                                t.txn_count = s.txn_count,
                                t.window_total_amount = s.window_total_amount,
                                t.max_single_amount = s.max_single_amount,
                                t.alert_type = s.alert_type,
                                t.severity = s.severity,
                                t.detected_at = s.detected_at
                            WHEN NOT MATCHED THEN INSERT (
                                alert_id, account_id, window_start, window_end,
                                txn_count, window_total_amount, max_single_amount,
                                alert_type, severity, detected_at
                            ) VALUES (
                                s.alert_id, s.account_id, s.window_start, s.window_end,
                                s.txn_count, s.window_total_amount, s.max_single_amount,
                                s.alert_type, s.severity, s.detected_at
                            )
                            """
                        )
                    finally:
                        batch_spark.catalog.dropTempView(alerts_view)
            finally:
                alerts_df.unpersist()

        LOGGER.info(
            "query=transactions_silver_fraud batch_id=%d txns_merged=%d fraud_alerts_upserted=%d",
            batch_id,
            txn_count,
            alerts_count,
        )
    finally:
        deduped_df.unpersist()


def _merge_silver_accounts(cfg: StreamingConfig, batch_df: Any, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    batch_spark = batch_df.sparkSession
    deduped_df = (
        deduplicate_latest_batch(
            batch_df,
            key_col="account_id",
            order_cols=[
                F.col("cdc_ts_ms").desc_nulls_last(),
                F.col("updated_at").desc(),
                F.col("kafka_offset").desc(),
            ],
        )
        .drop("kafka_offset")
        .withColumn("processed_at", F.current_timestamp())
    )

    with MERGE_LOCK:
        view_name = f"tmp_silver_accounts_{batch_id}"
        deduped_df.createOrReplaceTempView(view_name)
        try:
            batch_spark.sql(
                f"""
                MERGE INTO {cfg.silver_accounts_table} t
                USING {view_name} s
                ON t.account_id = s.account_id
                WHEN MATCHED AND COALESCE(s.cdc_ts_ms, 0) > COALESCE(t.cdc_ts_ms, -1) THEN UPDATE SET
                    t.customer_id = s.customer_id,
                    t.account_number = s.account_number,
                    t.account_type = s.account_type,
                    t.currency = s.currency,
                    t.status = s.status,
                    t.credit_limit = s.credit_limit,
                    t.created_at = s.created_at,
                    t.updated_at = s.updated_at,
                    t.cdc_op = s.cdc_op,
                    t.cdc_ts_ms = s.cdc_ts_ms,
                    t.processed_at = s.processed_at
                WHEN NOT MATCHED THEN INSERT (
                    account_id, customer_id, account_number, account_type,
                    currency, status, credit_limit, created_at, updated_at,
                    cdc_op, cdc_ts_ms, processed_at
                ) VALUES (
                    s.account_id, s.customer_id, s.account_number, s.account_type,
                    s.currency, s.status, s.credit_limit, s.created_at, s.updated_at,
                    s.cdc_op, s.cdc_ts_ms, s.processed_at
                )
                """
            )
        finally:
            batch_spark.catalog.dropTempView(view_name)

    LOGGER.info("query=accounts_silver batch_id=%d merged", batch_id)


def _merge_silver_merchants(cfg: StreamingConfig, batch_df: Any, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    batch_spark = batch_df.sparkSession
    deduped_df = (
        deduplicate_latest_batch(
            batch_df,
            key_col="merchant_id",
            order_cols=[
                F.col("cdc_ts_ms").desc_nulls_last(),
                F.col("updated_at").desc(),
                F.col("kafka_offset").desc(),
            ],
        )
        .drop("kafka_offset")
        .withColumn("processed_at", F.current_timestamp())
    )

    with MERGE_LOCK:
        view_name = f"tmp_silver_merchants_{batch_id}"
        deduped_df.createOrReplaceTempView(view_name)
        try:
            batch_spark.sql(
                f"""
                MERGE INTO {cfg.silver_merchants_table} t
                USING {view_name} s
                ON t.merchant_id = s.merchant_id
                WHEN MATCHED AND COALESCE(s.cdc_ts_ms, 0) > COALESCE(t.cdc_ts_ms, -1) THEN UPDATE SET
                    t.merchant_name = s.merchant_name,
                    t.mcc_code = s.mcc_code,
                    t.country_code = s.country_code,
                    t.risk_tier = s.risk_tier,
                    t.created_at = s.created_at,
                    t.updated_at = s.updated_at,
                    t.cdc_op = s.cdc_op,
                    t.cdc_ts_ms = s.cdc_ts_ms,
                    t.processed_at = s.processed_at
                WHEN NOT MATCHED THEN INSERT (
                    merchant_id, merchant_name, mcc_code, country_code,
                    risk_tier, created_at, updated_at, cdc_op, cdc_ts_ms, processed_at
                ) VALUES (
                    s.merchant_id, s.merchant_name, s.mcc_code, s.country_code,
                    s.risk_tier, s.created_at, s.updated_at, s.cdc_op, s.cdc_ts_ms, s.processed_at
                )
                """
            )
        finally:
            batch_spark.catalog.dropTempView(view_name)

    LOGGER.info("query=merchants_silver batch_id=%d merged", batch_id)


def _merge_silver_ledger_entries(cfg: StreamingConfig, batch_df: Any, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    batch_spark = batch_df.sparkSession
    deduped_df = (
        deduplicate_latest_batch(
            batch_df,
            key_col="ledger_entry_id",
            order_cols=[
                F.col("cdc_ts_ms").desc_nulls_last(),
                F.col("kafka_offset").desc(),
            ],
        )
        .drop("cdc_ts_ms", "kafka_offset")
        .withColumn("processed_at", F.current_timestamp())
    )

    with MERGE_LOCK:
        view_name = f"tmp_silver_ledger_{batch_id}"
        deduped_df.createOrReplaceTempView(view_name)
        try:
            batch_spark.sql(
                f"""
                MERGE INTO {cfg.silver_ledger_entries_table} t
                USING {view_name} s
                ON t.ledger_entry_id = s.ledger_entry_id
                WHEN NOT MATCHED THEN INSERT (
                    ledger_entry_id, transaction_id, account_id, entry_type,
                    amount, currency, event_time, created_at, cdc_op, processed_at
                ) VALUES (
                    s.ledger_entry_id, s.transaction_id, s.account_id, s.entry_type,
                    s.amount, s.currency, s.event_time, s.created_at, s.cdc_op, s.processed_at
                )
                """
            )
        finally:
            batch_spark.catalog.dropTempView(view_name)

    LOGGER.info("query=ledger_entries_silver batch_id=%d merged", batch_id)


def _wrap_foreach_batch(name: str, fn: Any) -> Any:
    def _runner(batch_df: Any, batch_id: int) -> None:
        try:
            fn(batch_df, batch_id)
        except Exception:
            LOGGER.exception("FATAL error in foreachBatch query=%s batch_id=%d", name, batch_id)
            raise
    return _runner


def start_streaming_queries(spark: Any, cfg: StreamingConfig) -> list[Any]:
    """Start all 5 concurrent Structured Streaming queries with persistent checkpoints."""
    os.makedirs(cfg.checkpoint_base_dir, exist_ok=True)
    ensure_iceberg_tables(spark, cfg)
    LOGGER.info("Verified all 7 Bronze/Silver Iceberg v2 tables exist.")

    # 1. Transactions Bronze Raw + DLQ
    txns_raw_stream = _read_kafka_stream(spark, cfg, cfg.transactions_topic)
    parsed_txns_bronze = build_parsed_transactions_df(txns_raw_stream)
    q_bronze_dlq = (
        parsed_txns_bronze.writeStream
        .queryName("transactions_bronze_dlq")
        .outputMode("append")
        .trigger(processingTime=cfg.trigger_interval)
        .option("checkpointLocation", cfg.checkpoint_dir("transactions_bronze_dlq"))
        .foreachBatch(
            _wrap_foreach_batch(
                "transactions_bronze_dlq",
                lambda df, bid: _merge_bronze_and_dlq(cfg, df, bid),
            )
        )
        .start()
    )

    # 2. Transactions Silver (watermarked dedup) + Sliding-Window Fraud Alerts
    txns_silver_stream = _read_kafka_stream(spark, cfg, cfg.transactions_topic)
    valid_txns_df = (
        build_valid_transactions_stream_df(build_parsed_transactions_df(txns_silver_stream))
        .withWatermark("event_time", cfg.watermark_delay)
        .dropDuplicates(["transaction_id"])
    )
    q_txns_silver = (
        valid_txns_df.writeStream
        .queryName("transactions_silver_and_fraud")
        .outputMode("append")
        .trigger(processingTime=cfg.trigger_interval)
        .option("checkpointLocation", cfg.checkpoint_dir("transactions_silver"))
        .foreachBatch(
            _wrap_foreach_batch(
                "transactions_silver_and_fraud",
                lambda df, bid: _merge_silver_txns_and_fraud(cfg, df, bid),
            )
        )
        .start()
    )

    # 3. Accounts Silver
    accounts_df = build_silver_accounts_df(_read_kafka_stream(spark, cfg, cfg.accounts_topic))
    q_accounts = (
        accounts_df.writeStream
        .queryName("accounts_silver")
        .outputMode("append")
        .trigger(processingTime=cfg.trigger_interval)
        .option("checkpointLocation", cfg.checkpoint_dir("accounts_silver"))
        .foreachBatch(
            _wrap_foreach_batch(
                "accounts_silver",
                lambda df, bid: _merge_silver_accounts(cfg, df, bid),
            )
        )
        .start()
    )

    # 4. Merchants Silver
    merchants_df = build_silver_merchants_df(_read_kafka_stream(spark, cfg, cfg.merchants_topic))
    q_merchants = (
        merchants_df.writeStream
        .queryName("merchants_silver")
        .outputMode("append")
        .trigger(processingTime=cfg.trigger_interval)
        .option("checkpointLocation", cfg.checkpoint_dir("merchants_silver"))
        .foreachBatch(
            _wrap_foreach_batch(
                "merchants_silver",
                lambda df, bid: _merge_silver_merchants(cfg, df, bid),
            )
        )
        .start()
    )

    # 5. Ledger Entries Silver (watermarked dedup)
    ledger_df = (
        build_silver_ledger_entries_df(_read_kafka_stream(spark, cfg, cfg.ledger_entries_topic))
        .withWatermark("event_time", cfg.watermark_delay)
        .dropDuplicates(["ledger_entry_id"])
    )
    q_ledger = (
        ledger_df.writeStream
        .queryName("ledger_entries_silver")
        .outputMode("append")
        .trigger(processingTime=cfg.trigger_interval)
        .option("checkpointLocation", cfg.checkpoint_dir("ledger_entries_silver"))
        .foreachBatch(
            _wrap_foreach_batch(
                "ledger_entries_silver",
                lambda df, bid: _merge_silver_ledger_entries(cfg, df, bid),
            )
        )
        .start()
    )

    queries = [q_bronze_dlq, q_txns_silver, q_accounts, q_merchants, q_ledger]
    LOGGER.info("Started %d concurrent Structured Streaming queries.", len(queries))
    return queries


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        force=True,
    )
    cfg = load_config()
    LOGGER.info(
        "Starting FinTech CDC Lakehouse streaming job (kafka=%s, iceberg_rest=%s, warehouse=%s, minio=%s, driver_mem=%s)",
        cfg.kafka_bootstrap_servers,
        cfg.iceberg_rest_uri,
        cfg.iceberg_warehouse,
        cfg.minio_endpoint,
        cfg.spark_driver_memory,
    )
    spark = build_spark_session("fintech-cdc-lakehouse", cfg, enable_ui=True)
    try:
        start_streaming_queries(spark, cfg)
        spark.streams.awaitAnyTermination()
    except Exception:
        LOGGER.exception("Streaming job terminated with unhandled exception.")
        raise


if __name__ == "__main__":
    main()
