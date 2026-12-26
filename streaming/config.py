"""Configuration and SparkSession builder for the FinTech CDC Lakehouse streaming job.

All Iceberg REST Catalog, warehouse, S3/MinIO endpoint, path-style access, region,
and credentials are configured explicitly on the SparkSession so the job does not
depend on empty server-side `/v1/config` defaults from tabulario/iceberg-rest.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class StreamingConfig:
    """Typed runtime configuration loaded from environment variables."""

    kafka_bootstrap_servers: str = "kafka:29092"
    accounts_topic: str = "fintech.public.accounts"
    merchants_topic: str = "fintech.public.merchants"
    transactions_topic: str = "fintech.public.transactions"
    ledger_entries_topic: str = "fintech.public.ledger_entries"

    iceberg_catalog_name: str = "lakehouse"
    iceberg_rest_uri: str = "http://iceberg-rest:8181"
    iceberg_warehouse: str = "s3://warehouse/"
    minio_endpoint: str = "http://minio:9000"
    aws_access_key_id: str = "admin"
    aws_secret_access_key: str = "password123"
    aws_region: str = "us-east-1"

    checkpoint_base_dir: str = "/opt/spark/checkpoints"
    warehouse_dir: str = "/tmp/spark-warehouse"
    spark_master: str = "local[2]"
    spark_driver_memory: str = "1024m"
    spark_shuffle_partitions: int = 4
    trigger_interval: str = "5 seconds"
    max_offsets_per_trigger: int = 1000
    watermark_delay: str = "10 minutes"

    bronze_namespace: str = "bronze"
    silver_namespace: str = "silver"

    @property
    def bronze_transactions_raw_table(self) -> str:
        return f"{self.iceberg_catalog_name}.{self.bronze_namespace}.transactions_raw"

    @property
    def bronze_transactions_dlq_table(self) -> str:
        return f"{self.iceberg_catalog_name}.{self.bronze_namespace}.transactions_dlq"

    @property
    def silver_accounts_table(self) -> str:
        return f"{self.iceberg_catalog_name}.{self.silver_namespace}.accounts"

    @property
    def silver_merchants_table(self) -> str:
        return f"{self.iceberg_catalog_name}.{self.silver_namespace}.merchants"

    @property
    def silver_transactions_table(self) -> str:
        return f"{self.iceberg_catalog_name}.{self.silver_namespace}.transactions"

    @property
    def silver_ledger_entries_table(self) -> str:
        return f"{self.iceberg_catalog_name}.{self.silver_namespace}.ledger_entries"

    @property
    def silver_fraud_alerts_table(self) -> str:
        return f"{self.iceberg_catalog_name}.{self.silver_namespace}.fraud_alerts"

    def checkpoint_dir(self, query_name: str) -> str:
        return os.path.join(self.checkpoint_base_dir, query_name)


def load_config() -> StreamingConfig:
    """Load streaming configuration from environment variables with local dev defaults."""
    return StreamingConfig(
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        accounts_topic=os.getenv("ACCOUNTS_TOPIC", "fintech.public.accounts"),
        merchants_topic=os.getenv("MERCHANTS_TOPIC", "fintech.public.merchants"),
        transactions_topic=os.getenv("TXN_TOPIC", "fintech.public.transactions"),
        ledger_entries_topic=os.getenv("LEDGER_ENTRIES_TOPIC", "fintech.public.ledger_entries"),
        iceberg_catalog_name=os.getenv("ICEBERG_CATALOG_NAME", "lakehouse"),
        iceberg_rest_uri=os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181"),
        iceberg_warehouse=os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse/"),
        minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "admin"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "password123"),
        aws_region=os.getenv("AWS_REGION", "us-east-1"),
        checkpoint_base_dir=os.getenv("CHECKPOINT_BASE_DIR", "/opt/spark/checkpoints"),
        warehouse_dir=os.getenv("SPARK_WAREHOUSE_DIR", "/tmp/spark-warehouse"),
        spark_master=os.getenv("SPARK_MASTER", "local[2]"),
        spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "1024m"),
        spark_shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")),
        trigger_interval=os.getenv("SPARK_TRIGGER_INTERVAL", "5 seconds"),
        max_offsets_per_trigger=int(os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER", "1000")),
        watermark_delay=os.getenv("SPARK_WATERMARK_DELAY", "10 minutes"),
    )


def build_spark_conf_map(
    cfg: StreamingConfig,
    *,
    enable_ui: bool = True,
    master_override: str | None = None,
    driver_memory_override: str | None = None,
    shuffle_partitions_override: int | None = None,
) -> dict[str, str]:
    """Return all Spark/Iceberg/S3 configuration key-value pairs (pure Python, testable)."""
    cat = cfg.iceberg_catalog_name
    shuffle_parts = (
        shuffle_partitions_override
        if shuffle_partitions_override is not None
        else cfg.spark_shuffle_partitions
    )
    driver_mem = driver_memory_override or cfg.spark_driver_memory
    master = master_override or cfg.spark_master

    return {
        "spark.master": master,
        "spark.driver.memory": driver_mem,
        "spark.sql.shuffle.partitions": str(shuffle_parts),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.ansi.enabled": "false",
        "spark.sql.warehouse.dir": cfg.warehouse_dir,
        "spark.ui.enabled": "true" if enable_ui else "false",
        "spark.ui.port": "4040",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"spark.sql.catalog.{cat}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{cat}.type": "rest",
        f"spark.sql.catalog.{cat}.uri": cfg.iceberg_rest_uri,
        f"spark.sql.catalog.{cat}.warehouse": cfg.iceberg_warehouse,
        f"spark.sql.catalog.{cat}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"spark.sql.catalog.{cat}.s3.endpoint": cfg.minio_endpoint,
        f"spark.sql.catalog.{cat}.s3.path-style-access": "true",
        f"spark.sql.catalog.{cat}.s3.access-key-id": cfg.aws_access_key_id,
        f"spark.sql.catalog.{cat}.s3.secret-access-key": cfg.aws_secret_access_key,
        f"spark.sql.catalog.{cat}.client.region": cfg.aws_region,
        "spark.sql.defaultCatalog": cat,
        "spark.sql.iceberg.check-nullability": "false",
        "spark.sql.streaming.stopGracefullyOnShutdown": "true",
    }


def build_spark_session(
    app_name: str = "fintech-cdc-lakehouse",
    cfg: StreamingConfig | None = None,
    *,
    enable_ui: bool = True,
    master_override: str | None = None,
    driver_memory_override: str | None = None,
    shuffle_partitions_override: int | None = None,
) -> Any:
    """Create a configured SparkSession with Iceberg REST + MinIO/Silo S3FileIO."""
    from pyspark.sql import SparkSession

    resolved_cfg = cfg or load_config()
    conf_map = build_spark_conf_map(
        resolved_cfg,
        enable_ui=enable_ui,
        master_override=master_override,
        driver_memory_override=driver_memory_override,
        shuffle_partitions_override=shuffle_partitions_override,
    )

    builder = SparkSession.builder.appName(app_name)
    for key, value in conf_map.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
