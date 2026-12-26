"""Resolve atomic Iceberg REST Catalog metadata-location pointers into DuckDB views.

Why this bridge exists:
  Iceberg REST Catalog (JDBC backend) commits metadata atomically in PostgreSQL and
  does NOT write `metadata/version-hint.text` to S3. DuckDB's `iceberg_scan()` looks
  for `version-hint.text` when given only a table directory.

  This script queries:
      GET {ICEBERG_REST_URI}/v1/namespaces/{namespace}/tables/{table}
  extracts the exact `metadata-location` (`s3://warehouse/.../metadata/NNNNN-....metadata.json`),
  configures DuckDB's persistent S3 secret for MinIO/Silo, and binds/refreshes views
  inside schema `iceberg_src` using:
      iceberg_scan('<metadata_location>')
"""

from __future__ import annotations

import json
import os
import sys
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

# Default tables mirrored into DuckDB schema `iceberg_src`
DEFAULT_TABLE_MAPPINGS: tuple[tuple[str, str, str], ...] = (
    ("silver", "accounts", "silver_accounts"),
    ("silver", "merchants", "silver_merchants"),
    ("silver", "transactions", "silver_transactions"),
    ("silver", "ledger_entries", "silver_ledger_entries"),
    ("silver", "fraud_alerts", "silver_fraud_alerts"),
    ("bronze", "transactions_dlq", "bronze_transactions_dlq"),
)


@dataclass(frozen=True)
class ResolverConfig:
    iceberg_rest_uri: str
    minio_endpoint: str
    minio_use_ssl: bool
    minio_access_key: str
    minio_secret_key: str
    aws_region: str
    duckdb_path: str
    source_schema: str = "iceberg_src"
    duckdb_memory_limit: str = "512MB"
    duckdb_threads: int = 2
    http_timeout_seconds: int = 15
    http_retries: int = 5


def parse_s3_endpoint(raw_endpoint: str) -> tuple[str, bool]:
    """Normalize MinIO/Silo endpoint into (host:port, use_ssl) for DuckDB S3 secret."""
    value = raw_endpoint.strip()
    if not value:
        raise ValueError("MINIO_ENDPOINT must not be empty")
    if value.startswith(("http://", "https://")):
        parsed = urlparse(value)
        if not parsed.netloc:
            raise ValueError(f"Invalid MINIO_ENDPOINT URL: {raw_endpoint!r}")
        return parsed.netloc, parsed.scheme == "https"
    return value.rstrip("/"), False


def load_config() -> ResolverConfig:
    """Load resolver settings from environment variables with local Docker defaults."""
    endpoint, use_ssl = parse_s3_endpoint(os.getenv("MINIO_ENDPOINT", "minio:9000"))
    return ResolverConfig(
        iceberg_rest_uri=os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181").rstrip("/"),
        minio_endpoint=endpoint,
        minio_use_ssl=use_ssl,
        minio_access_key=os.getenv("MINIO_ROOT_USER", os.getenv("AWS_ACCESS_KEY_ID", "admin")),
        minio_secret_key=os.getenv("MINIO_ROOT_PASSWORD", os.getenv("AWS_SECRET_ACCESS_KEY", "password123")),
        aws_region=os.getenv("AWS_REGION", "us-east-1"),
        duckdb_path=os.getenv("DUCKDB_PATH", "/app/data/fintech_gold.duckdb"),
        source_schema=os.getenv("ICEBERG_SRC_SCHEMA", "iceberg_src"),
        duckdb_memory_limit=os.getenv("DUCKDB_MEMORY_LIMIT", "512MB"),
        duckdb_threads=int(os.getenv("DUCKDB_THREADS", "2")),
    )


def _sql_escape_literal(value: str) -> str:
    return value.replace("'", "''")


def build_s3_secret_sql(cfg: ResolverConfig) -> str:
    """Build DuckDB persistent S3 secret DDL for MinIO/Silo path-style access."""
    key_id = _sql_escape_literal(cfg.minio_access_key)
    secret = _sql_escape_literal(cfg.minio_secret_key)
    region = _sql_escape_literal(cfg.aws_region)
    endpoint = _sql_escape_literal(cfg.minio_endpoint)
    use_ssl = "true" if cfg.minio_use_ssl else "false"
    return (
        "CREATE OR REPLACE PERSISTENT SECRET minio_s3 (\n"
        "    TYPE S3,\n"
        f"    KEY_ID '{key_id}',\n"
        f"    SECRET '{secret}',\n"
        f"    REGION '{region}',\n"
        f"    ENDPOINT '{endpoint}',\n"
        f"    USE_SSL {use_ssl},\n"
        "    URL_STYLE 'path'\n"
        ");"
    )


def build_view_sql(source_schema: str, view_name: str, metadata_location: str) -> str:
    """Build DuckDB CREATE OR REPLACE VIEW statement backed by iceberg_scan().

    Note: Do NOT pass `allow_moved_paths = true` when passing an explicit
    `.metadata.json` file path in DuckDB 1.2.2 — DuckDB appends
    `/metadata/snap-*.avro` to the `.metadata.json` path itself when enabled.
    Because Spark writes exact `s3://warehouse/...` URIs to MinIO/Silo,
    direct metadata scanning resolves every manifest and Parquet file cleanly.
    """
    if not metadata_location or not metadata_location.startswith("s3://"):
        raise ValueError(
            f"Expected s3:// metadata-location for {source_schema}.{view_name}, got: {metadata_location!r}"
        )
    escaped_loc = _sql_escape_literal(metadata_location)
    return (
        f"CREATE OR REPLACE VIEW {source_schema}.{view_name} AS\n"
        "SELECT * FROM iceberg_scan(\n"
        f"    '{escaped_loc}'\n"
        ");"
    )


def fetch_metadata_location(
    cfg: ResolverConfig,
    namespace: str,
    table: str,
    session: Any | None = None,
) -> str:
    """Query Iceberg REST Catalog for the atomic current metadata-location of a table."""
    url = f"{cfg.iceberg_rest_uri}/v1/namespaces/{namespace}/tables/{table}"
    if session is not None:
        http = session
    else:
        import requests

        http = requests
    last_exc: Exception | None = None
    for attempt in range(1, cfg.http_retries + 1):
        try:
            resp = http.get(url, timeout=cfg.http_timeout_seconds)
            if resp.status_code != 200:
                raise RuntimeError(
                    f"Iceberg REST GET {url} returned HTTP {resp.status_code}: {resp.text[:300]}"
                )
            payload = resp.json()
            metadata_location = payload.get("metadata-location", "")
            if not isinstance(metadata_location, str) or not metadata_location.startswith("s3://"):
                raise ValueError(
                    f"Invalid metadata-location in response for {namespace}.{table}: {metadata_location!r}"
                )
            return metadata_location
        except Exception as exc:
            last_exc = exc
            if attempt < cfg.http_retries:
                time.sleep(min(2 * attempt, 5))
    raise RuntimeError(
        f"Failed to resolve metadata-location for {namespace}.{table} after {cfg.http_retries} attempts: {last_exc}"
    )


def resolve_iceberg_views(
    cfg: ResolverConfig | None = None,
    table_mappings: tuple[tuple[str, str, str], ...] = DEFAULT_TABLE_MAPPINGS,
) -> dict[str, Any]:
    """Resolve all Iceberg REST tables and bind/validate DuckDB views in `iceberg_src`."""
    import duckdb
    import requests

    cfg = cfg or load_config()
    parent_dir = os.path.dirname(os.path.abspath(cfg.duckdb_path))
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)

    resolved: dict[str, dict[str, Any]] = {}
    session = requests.Session()
    try:
        for namespace, table, view_name in table_mappings:
            meta_loc = fetch_metadata_location(cfg, namespace, table, session=session)
            resolved[view_name] = {
                "namespace": namespace,
                "table": table,
                "metadata_location": meta_loc,
            }
    finally:
        session.close()

    con = duckdb.connect(cfg.duckdb_path)
    try:
        con.execute(f"SET memory_limit = '{_sql_escape_literal(cfg.duckdb_memory_limit)}';")
        con.execute(f"SET threads = {int(cfg.duckdb_threads)};")
        con.execute("LOAD httpfs;")
        con.execute("LOAD avro;")
        con.execute("LOAD iceberg;")
        con.execute(build_s3_secret_sql(cfg))
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {cfg.source_schema};")

        for _, _, view_name in table_mappings:
            meta_loc = resolved[view_name]["metadata_location"]
            con.execute(build_view_sql(cfg.source_schema, view_name, meta_loc))
            row_count = int(
                con.execute(f"SELECT COUNT(*) FROM {cfg.source_schema}.{view_name};").fetchone()[0]
            )
            resolved[view_name]["row_count"] = row_count
    finally:
        con.close()

    return {
        "duckdb_path": cfg.duckdb_path,
        "iceberg_rest_uri": cfg.iceberg_rest_uri,
        "source_schema": cfg.source_schema,
        "minio_endpoint": cfg.minio_endpoint,
        "tables": resolved,
    }


def main() -> int:
    report = resolve_iceberg_views()
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
