"""Typed configuration for the FinTech OLTP & Chaos Producer."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ProducerConfig:
    """PostgreSQL and Kafka connection configuration loaded from env vars."""

    pg_host: str = "localhost"
    pg_port: int = 5432
    pg_user: str = "fintech"
    pg_password: str = "fintech_secret"
    pg_db: str = "fintech_oltp"
    kafka_bootstrap_servers: str = "localhost:9092"
    txn_topic: str = "fintech.public.transactions"

    def pg_connect_kwargs(self) -> dict[str, Any]:
        """Return keyword arguments suitable for psycopg2.connect()."""
        return {
            "host": self.pg_host,
            "port": self.pg_port,
            "user": self.pg_user,
            "password": self.pg_password,
            "dbname": self.pg_db,
        }


def load_config() -> ProducerConfig:
    """Load producer configuration from environment variables with local defaults."""
    pg_host = os.getenv("PG_HOST") or os.getenv("POSTGRES_HOST") or "localhost"
    pg_port_raw = os.getenv("PG_PORT") or os.getenv("POSTGRES_PORT") or "5432"
    pg_user = os.getenv("PG_USER") or os.getenv("POSTGRES_USER") or "fintech"
    pg_password = os.getenv("PG_PASSWORD") or os.getenv("POSTGRES_PASSWORD") or "fintech_secret"
    pg_db = os.getenv("PG_DB") or os.getenv("POSTGRES_DB") or "fintech_oltp"
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS") or "localhost:9092"
    txn_topic = os.getenv("TXN_TOPIC") or "fintech.public.transactions"

    return ProducerConfig(
        pg_host=pg_host,
        pg_port=int(pg_port_raw),
        pg_user=pg_user,
        pg_password=pg_password,
        pg_db=pg_db,
        kafka_bootstrap_servers=kafka_bootstrap_servers,
        txn_topic=txn_topic,
    )
