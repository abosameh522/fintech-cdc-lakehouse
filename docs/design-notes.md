# Design Notes & Production Post-Mortems

> Technical internals, design trade-offs, live integration bugs encountered during development, memory engineering measurements, and a 100× scaling roadmap for this repository.

---

## Table of Contents

1. [PostgreSQL Logical Replication & Debezium CDC Under the Hood](#1-postgresql-logical-replication--debezium-cdc-under-the-hood)
2. [Why Apache Iceberg v2 + REST Catalog + Silo/MinIO Beats Raw Parquet](#2-why-apache-iceberg-v2--rest-catalog--silominio-beats-raw-parquet)
3. [Spark Structured Streaming, Idempotent Iceberg Sinks, DLQ & Exact Financial Arithmetic](#3-spark-structured-streaming-idempotent-iceberg-sinks-dlq--exact-financial-arithmetic)
4. [Integration Issues Caught & Resolved in CI](#4-integration-issues-caught--resolved-in-ci)
5. [Memory Engineering & Chaos Recovery Measurements](#5-memory-engineering--chaos-recovery-measurements)
6. [What Breaks First at 100× Scale — Production Migration Path](#6-what-breaks-first-at-100-scale--production-migration-path)

---

## 1. PostgreSQL Logical Replication & Debezium CDC Under the Hood

### Why Not Poll OLTP with `SELECT ... WHERE updated_at > ?`?
Query-based polling breaks down quickly in financial systems:
- **Missed deletes and intermediate state transitions**: If a transaction transitions `PENDING -> COMPLETED -> REVERSED` between two polls, polling sees only the final row and loses the intermediate state history.
- **Clock skew & uncommitted visibility**: Two concurrent transactions can acquire `NOW()` timestamps in one order and commit in the reverse order. A high-watermark poll advances past the slower transaction and permanently drops it.
- **OLTP contention**: High-frequency analytical scans compete for shared buffers, I/O bandwidth, and autovacuum headroom with live payment writes.

### How `wal_level=logical` + `pgoutput` + `REPLICA IDENTITY FULL` Work
PostgreSQL already writes every committed mutation sequentially to its **Write-Ahead Log (WAL)** for crash recovery. Log-based CDC turns that durability log into a streaming event bus without issuing repeated `SELECT` queries against hot tables:

1. **`wal_level=logical` ([docker-compose.yml](../docker-compose.yml))**:
   Enriches WAL records with catalog/relation context (relation IDs, column metadata, transaction boundaries) so PostgreSQL's **logical decoding** engine can reconstruct row-level changes (`INSERT`, `UPDATE`, `DELETE`) in exact commit (LSN) order.
2. **`pgoutput` Output Plugin ([infra/debezium/fintech-pg-connector.json](../infra/debezium/fintech-pg-connector.json))**:
   Built directly into PostgreSQL 10+ (zero third-party C extensions like `wal2json` required). It streams compact binary logical replication messages over a persistent `walsender` connection backed by:
   - A **replication slot** (`slot.name=fintech_cdc_slot`) acting as a durable cursor that prevents PostgreSQL from recycling WAL segments Debezium has not yet acknowledged via `confirmed_flush_lsn`.
   - A **filtered publication** (`publication.name=fintech_cdc_pub`, `publication.autocreate.mode=filtered`) scoping decoding strictly to `public.accounts`, `public.merchants`, `public.transactions`, and `public.ledger_entries`.
3. **ReorderBuffer & Exact Commit Ordering**:
   Internally, PostgreSQL's `ReorderBuffer` buffers changes per in-flight transaction ID (`txId`) and emits them **only upon `COMMIT`** — rolled-back transactions are silently discarded and never leak into Kafka.
4. **`REPLICA IDENTITY FULL` ([infra/postgres/init.sql](../infra/postgres/init.sql))**:
   By default (`REPLICA IDENTITY DEFAULT`), PostgreSQL logs only the primary key in the `before` image of an `UPDATE` or `DELETE`. Setting `ALTER TABLE ... REPLICA IDENTITY FULL;` emits the complete prior row image in `before` for every change, enabling downstream audit trails and reversal diagnostics.
   - **Trade-off**: Write amplification in WAL increases proportionally to row width on `UPDATE`/`DELETE` (minimal for append-heavy `transactions`/`ledger_entries`, meaningful for wide hot tables updated frequently).
5. **Initial Snapshot + Streaming Hand-off (`snapshot.mode=initial`)**:
   On first boot, Debezium exports a consistent snapshot (via `REPEATABLE READ` transaction pinned at a specific LSN), publishes `op="r"` records, then resumes streaming WAL changes strictly after that LSN — avoiding gaps during initial backfill.
6. **Operational Hazard — Replication Slot Bloat**:
   If Debezium stops for hours while OLTP writes continue, `fintech_cdc_slot` pins old WAL segments on disk until the primary runs out of storage. This connector sets `"heartbeat.interval.ms": "10000"` to keep `confirmed_flush_lsn` advancing during quiet periods, and production deployments should alert on `pg_replication_slots.restart_lsn` lag and enforce `max_slot_wal_keep_size`.

### Why `"decimal.handling.mode": "string"`?
Debezium defaults to `"precise"` (base64-encoded big-endian unscaled byte arrays in JSON) or offers `"double"` (IEEE-754 floating-point, unsuitable for currency). Setting `"decimal.handling.mode": "string"` serializes `NUMERIC(18, 4)` as exact strings like `"740.7900"` and `"0.0000"` — readable, schema-registry-free for JSON CDC, and lossless end-to-end when parsed directly into `DecimalType(18, 4)` and `decimal.Decimal`.

---

## 2. Why Apache Iceberg v2 + REST Catalog + Silo/MinIO Beats Raw Parquet

Writing raw Parquet files straight into S3 (`s3://bucket/transactions/date=.../part-*.parquet`) treats object storage like a filesystem — and object stores do not provide atomic directory renames or multi-file transactions.

| Capability | Raw Parquet on S3 | Apache Iceberg v2 + REST Catalog (JDBC) |
|---|---|---|
| **Atomic Commits & Reader Isolation** | Readers see half-written directories during streaming writes; failed jobs leave partial files. | **Optimistic Concurrency Control (OCC)** on a single atomic pointer swap (`metadata-location`) in PostgreSQL JDBC. Readers always query one complete, immutable snapshot. |
| **Upserts / Deduplication (`MERGE INTO`)** | Requires manual partition rewrites and custom locking. | First-class v2 row-level **copy-on-write / merge-on-read** `MERGE INTO` semantics used across Bronze DLQ, Silver, and Fraud Alert tables. |
| **Time Travel & Auditability** | Lost once files are overwritten or deleted. | Every commit creates a new numbered `NNNNN-<uuid>.metadata.json` snapshot pointing to an immutable manifest list (Avro). Auditors can query exact historical ledger state as of any snapshot. |
| **Schema & Partition Evolution** | Renaming columns or changing partition granularity breaks old readers or forces full rewrites. | Field IDs decouple physical Parquet columns from logical names; hidden partitioning (`days(event_time)`) prunes partitions without exposing synthetic `dt` columns. |
| **Metadata Pruning Speed** | Expensive `LIST` calls across S3 prefixes as partitions grow. | Hierarchical manifest lists and manifest files store min/max column bounds per data file, avoiding O(files) S3 LIST calls. |

### Why Iceberg REST Catalog (Not `HadoopCatalog`)?
`HadoopCatalog` commits by writing `metadata/version-hint.text` directly to storage, which relies on atomic rename semantics that object stores lack (unsafe for concurrent writers on S3/MinIO). The **Iceberg REST Catalog** (`tabulario/iceberg-rest:1.6.0` backed by PostgreSQL `iceberg_catalog`) centralizes atomic compare-and-swap commits behind an HTTP contract (`/v1/namespaces/{ns}/tables/{tbl}`) and decouples compute engines (Spark writer, DuckDB reader, or Trino/Flink).

The one seam this creates — DuckDB expects `version-hint.text` if handed a table directory — is handled by [analytics/resolve_iceberg_views.py](../analytics/resolve_iceberg_views.py), which fetches the atomic `metadata-location` from the REST API and binds `iceberg_src.*` views directly to that immutable snapshot URI.

### Small-Files & Compaction Trade-Off
Micro-batch streaming with a 5-second trigger interval (`trigger(processingTime='5 seconds')`) writes small Parquet files and a new snapshot on every active batch. Over days at high throughput, this causes slow query planning and lower columnar compression efficiency.

In production, scheduled offline maintenance jobs run Iceberg procedures:
- `CALL lakehouse.system.rewrite_data_files(table => 'silver.transactions', strategy => 'binpack')` (compact small files to ~128–512 MB).
- `CALL lakehouse.system.expire_snapshots(table => 'silver.transactions', older_than => ...)` (reclaim obsolete snapshot metadata).
- `CALL lakehouse.system.remove_orphan_files(...)` (clean up failed task uploads).
- Tuning `write.target-file-size-bytes` and using longer triggers or Iceberg v2 fanout writers where sub-5s visibility isn't required.

---

## 3. Spark Structured Streaming, Idempotent Iceberg Sinks, DLQ & Exact Financial Arithmetic

### Stateful Architecture: 5 Concurrent Queries, Zero Python UDFs
[streaming/cdc_lakehouse_job.py](../streaming/cdc_lakehouse_job.py) runs **5 concurrent Structured Streaming queries** inside a single `SparkSession` (`local[2]`, `--driver-memory 1024m`), using **zero Python UDFs** (pure JVM Catalyst / Spark SQL expressions in [streaming/transformations.py](../streaming/transformations.py)) to avoid Python worker fork memory overhead and serialization latency:

1. `transactions_bronze_dlq`: Raw Kafka audit archive (`bronze.transactions_raw`) + Dead Letter Queue (`bronze.transactions_dlq`).
2. `transactions_silver_and_fraud`: Watermarked dedup (`silver.transactions`) + 5-min/1-min sliding-window fraud engine (`silver.fraud_alerts`).
3. `accounts_silver`: Dimension CDC upsert (`silver.accounts`).
4. `merchants_silver`: Dimension CDC upsert (`silver.merchants`).
5. `ledger_entries_silver`: Watermarked dedup double-entry ledger (`silver.ledger_entries`).

A process-local `MERGE_LOCK = threading.Lock()` serializes `MERGE INTO` commits across the 5 queries inside the single driver JVM so simultaneous micro-batch triggers avoid unnecessary concurrent catalog retries.

### Checkpointing + Watermarking + Defense-in-Depth Idempotency
Streaming pipelines achieve **effectively-once** semantics by stacking independent layers rather than trusting any single one:

```text
Kafka (at-least-once replay after SIGKILL)
  -> Layer 1: POSIX atomic Spark checkpoints (/opt/spark/checkpoints/<query>/offsets)
  -> Layer 2: .withWatermark("event_time", "10 minutes").dropDuplicates(["transaction_id"])
  -> Layer 3: Within-batch Window row_number() dedup (latest cdc_ts_ms, updated_at, kafka_offset)
  -> Layer 4: Idempotent Iceberg MERGE INTO keyed on deterministic primary / SHA-256 IDs
```

Why Layer 4 (`MERGE INTO`) matters:
- Spark's state store evicts keys older than the watermark (`10 minutes`) to keep memory bounded. If a duplicate webhook arrives 15 minutes late — or if a checkpoint replay re-emits an already-committed row across a restart — `dropDuplicates()` alone can let it through.
- With `MERGE INTO ... ON t.transaction_id = s.transaction_id` (and `WHEN MATCHED AND COALESCE(s.cdc_ts_ms, 0) > COALESCE(t.cdc_ts_ms, -1) THEN UPDATE`), even full-topic replays cannot double-count a transaction.
- For `bronze.transactions_raw` and `bronze.transactions_dlq`, the deterministic key is `sha2(concat_ws('|', kafka_topic, kafka_partition, kafka_offset), 256)`. Reprocessing the same Kafka offset produces the exact same hash and becomes a no-op under `WHEN NOT MATCHED THEN INSERT`.

### Solving Spark 3.5's Multi-Stateful `update` Mode Limitation (Real-Time Fraud Engine)
Spark 3.5 forbids chaining two stateful streaming operators (`dropDuplicates` followed by windowed `groupBy`) in `update` output mode (`AnalysisException: Multiple streaming aggregations / stateful operations...`).

Instead of sacrificing deduplication or falling back to a separate batch job, `transactions_silver_and_fraud` uses a single-`foreachBatch` pattern:
1. Run watermarked streaming deduplication (`dropDuplicates(["transaction_id"])`) in `append` mode.
2. Inside `foreachBatch`, `MERGE INTO` deduplicated rows into `lakehouse.silver.transactions`.
3. Immediately compute the affected `[min(event_time) - 5 min, max(event_time) + 5 min]` bounding window per touched `account_id`, join against the newly consistent `lakehouse.silver.transactions` Iceberg table, evaluate `F.window("event_time", "5 minutes", "1 minute")`, filter to complete windows (`w.start >= min_ev` and `w.end <= max_ev`) so partially-scanned edge windows can never clobber existing alerts, and classify:
   - `HIGH_VELOCITY` (`MEDIUM`): `txn_count >= 5`
   - `AMOUNT_SPIKE` (`HIGH`): `window_total_amount >= 5000.0000` OR `max_single_amount >= 3000.0000`
   - `HIGH_VELOCITY_AND_SPIKE` (`CRITICAL`): both thresholds met
4. Upsert triggered alerts via `MERGE INTO lakehouse.silver.fraud_alerts` keyed on deterministic `sha2(account_id|window_start|window_end, 256)`.

This gives sub-10-second alert latency, exact deduplicated counts and `DECIMAL(18, 4)` totals, full idempotency across `SIGKILL` replays, and lower JVM streaming state memory.

### Dead Letter Queue (DLQ) Isolation
Every field in [streaming/schemas.py](../streaming/schemas.py) is parsed as `STRING` first, validated in order by pure Spark SQL predicates matching the Python reference validator (`validate_transaction_payload`), and classified into one of 5 deterministic error codes:
`MALFORMED_JSON` -> `MISSING_REQUIRED_FIELD` -> `INVALID_DECIMAL` -> `INVALID_AMOUNT` -> `INVALID_TIMESTAMP`.
Only rows with `error_code IS NULL` enter Silver; invalid rows are routed idempotently to `lakehouse.bronze.transactions_dlq`.

### Exact `DECIMAL(18, 4)` Financial Arithmetic End-to-End
Floating-point (`FLOAT` / `DOUBLE`) cannot represent `0.10` or `0.20` exactly in binary IEEE-754 (`0.1 + 0.2 == 0.30000000000000004`). Over millions of ledger entries, rounding drift breaks reconciliation and compliance checks.

| Layer | Type / Config | Enforcement Point |
|---|---|---|
| **PostgreSQL 16** | `NUMERIC(18, 4)` | [infra/postgres/init.sql](../infra/postgres/init.sql) (zero `FLOAT`/`DOUBLE`/`REAL`) |
| **Debezium Connect 2.7.3** | `"decimal.handling.mode": "string"` | [infra/debezium/fintech-pg-connector.json](../infra/debezium/fintech-pg-connector.json) |
| **Python Producer** | `decimal.Decimal` (rejects `float`, `bool`, `NaN`, `Inf`) | [`to_money()`](../producer/models.py) quantized to `0.0001` (`ROUND_HALF_UP`) |
| **PySpark / Iceberg v2** | `DecimalType(18, 4)` + regex `^-?[0-9]{1,14}(\.[0-9]{1,4})?$` | [streaming/transformations.py](../streaming/transformations.py), [streaming/iceberg_ddl.py](../streaming/iceberg_ddl.py) |
| **DuckDB / dbt Gold** | `DECIMAL(18, 4)` | Verified in CI via `information_schema.columns` across all 9 Gold monetary columns |
| **Reconciliation Gate** | `decimal.Decimal`, tolerance = `Decimal('0.0000')` | [analytics/reconcile.py](../analytics/reconcile.py) exits `1` on even a `0.0001` variance |

---

## 4. Integration Issues Caught & Resolved in CI

Every issue below was reproduced against live Docker containers in GitHub Actions and fixed in the codebase:

### 1. Upstream MinIO Image Removal -> `pgsty/silo` & `pgsty/mc` + Portable `iceberg-rest` Healthcheck
- **Symptom**: Docker Hub pulls for `minio/minio` and `minio/mc` failed completely (removed from Docker Hub in September 2026; `quay.io/minio/*` gated behind auth on September 24, 2026). Separately, `tabulario/iceberg-rest:1.6.0` stayed `unhealthy` because its slim base image ships without `curl`.
- **Fix (`527b496`, `b013d8b`)**: Migrated to the drop-in S3-compatible forks `pgsty/silo:RELEASE.2026-12-16T00-00-00Z` and `pgsty/mc:RELEASE.2026-12-16T00-00-00Z` (identical S3 API, `/minio/health/live`, and `mc` CLI). Replaced `iceberg-rest`'s healthcheck with a fallback chain: `curl` -> `wget` -> pure Bash `/dev/tcp/127.0.0.1/8181` asserting HTTP `200`.

### 2. Spark 3.5 `foreachBatch` Child `SparkSession` Temp-View Isolation
- **Symptom**: `_merge_bronze_and_dlq` threw `TABLE_OR_VIEW_NOT_FOUND: tmp_bronze_raw_0` immediately after calling `raw_df.createOrReplaceTempView("tmp_bronze_raw_0")`.
- **Root Cause**: In Spark 3.5 Structured Streaming, each `foreachBatch` callback runs with a cloned child `SparkSession` (`batch_df.sparkSession`). Temp views live in the child session's catalog, whereas `spark.sql(...)` searched the parent session's catalog.
- **Fix (`1e66864`)**: Updated all 5 `foreachBatch` merge handlers in [streaming/cdc_lakehouse_job.py](../streaming/cdc_lakehouse_job.py) to bind `batch_spark = batch_df.sparkSession` for SQL, table reads, and temp view cleanup.

### 3. Iceberg Static Nullability Analysis & Stale REST Catalog Cache
- **Symptom**: Iceberg rejected `MERGE INTO` writes claiming `ingested_at` (`NOT NULL`) was nullable after Catalyst planned `dropDuplicates()`. Separately, a separate read-only Spark verifier process saw stale row counts after Spark Streaming committed new snapshots.
- **Root Cause**: Spark's optimizer conservatively widens nullability across some shuffle/dedup plans even for `F.current_timestamp()`, and Iceberg's `SparkCatalog` caches table metadata by default across queries in a long-lived reader JVM.
- **Fix (`1ec9827`, `7deaec8`)**: Moved `dropDuplicates()` before `F.current_timestamp()` in Bronze projections, set `spark.sql.iceberg.check-nullability=false` (Parquet still enforces runtime `NOT NULL`), and configured `spark.sql.catalog.lakehouse.cache-enabled=false` + `REFRESH TABLE` in the verifier.

### 4. `from_json` `PERMISSIVE` Mode Misclassifying Truncated JSON
- **Symptom**: Truncated JSON containing `"op":"c"` before cutting off mid-object landed in `bronze.transactions_dlq` with `error_code = 'MISSING_REQUIRED_FIELD'` instead of `'MALFORMED_JSON'`.
- **Root Cause**: Spark's `from_json(..., schema, {"mode": "PERMISSIVE"})` partially parses fields that appear before the syntax error and fills the remainder with `NULL`. Because `op` parsed while `after` stayed `NULL`, checking `after.isNull()` masked the syntax error.
- **Fix (`3425d94`)**: Added `StructField("_corrupt_record", StringType(), nullable=True)` with `"columnNameOfCorruptRecord": "_corrupt_record"` in [streaming/transformations.py](../streaming/transformations.py) so `parsed_env._corrupt_record.isNotNull()` classifies truncated JSON as `MALFORMED_JSON`.

### 5. DuckDB 1.2.2 `allow_moved_paths = true` Path Corruption Bug
- **Symptom**: Calling `iceberg_scan('s3://warehouse/silver/transactions/metadata/00001-....metadata.json', allow_moved_paths = true)` failed with HTTP 404 requesting `.../00001-....metadata.json/metadata/snap-*.avro`.
- **Root Cause**: DuckDB 1.2.2's `allow_moved_paths` rewrite treats the input URI as a table directory and appends `/metadata/...` onto the `.metadata.json` filename itself.
- **Fix (`d7188b2`)**: Omitted `allow_moved_paths = true` in [`build_view_sql()`](../analytics/resolve_iceberg_views.py). Because Spark writes canonical `s3://warehouse/...` URIs into the manifest lists, direct `.metadata.json` scanning resolves all manifests and Parquet files cleanly.

### 6. DuckDB 1.2.2 Concurrent `avro` Extension Init Race Under dbt
- **Symptom**: With `threads: 2` in dbt `profiles.yml`, `dbt run` failed intermittently when two staging models ran concurrently with `read_avro: function already exists`.
- **Root Cause**: DuckDB's `iceberg` extension lazily loads `avro` to read Iceberg manifest files; two concurrent dbt worker threads raced to initialize `avro` inside the same session.
- **Fix (`8e8ddeb`)**: Pre-baked `avro` alongside `httpfs` and `iceberg` in [docker/analytics/Dockerfile](../docker/analytics/Dockerfile), explicitly loaded all three in order (`LOAD httpfs; LOAD avro; LOAD iceberg;`) in [analytics/resolve_iceberg_views.py](../analytics/resolve_iceberg_views.py) and [analytics/dbt_fintech/profiles.yml](../analytics/dbt_fintech/profiles.yml), and set dbt model scheduling to `threads: 1` while keeping DuckDB's vectorized execution engine at `settings.threads: 2`.

*(Note on CI runner Python version — `b520794`: GitHub's `ubuntu-latest` switched default `python3` to Python 3.14, causing `duckdb==1.2.2` to fall back to a slow C++ source build inside the host test venv. Pinning `actions/setup-python@v5` to `python-version: "3.12"` restored prebuilt wheel installs.)*

---

## 5. Memory Engineering & Chaos Recovery Measurements

Running PostgreSQL 16, Kafka (KRaft), Debezium Connect, Silo/MinIO, Iceberg REST Catalog, PySpark 3.5.3 Structured Streaming, and DuckDB + dbt simultaneously inside a `< 9 GB` Docker budget relies on a few targeted choices:
- **KRaft mode** eliminates Zookeeper (~300–512 MB saved).
- **Baked JARs & extensions** ([docker/spark/Dockerfile](../docker/spark/Dockerfile), [docker/analytics/Dockerfile](../docker/analytics/Dockerfile)) prevent Ivy/Maven download spikes and network flakiness at startup.
- **Zero Python UDFs** in Spark avoids forked `python3` daemon workers per Spark task thread.
- **Tight heap & buffer caps**: `shared_buffers=128MB`, `KAFKA_HEAP_OPTS="-Xms384m -Xmx512m"`, Debezium `HEAP_OPTS="-Xms384m -Xmx512m"`, Iceberg REST `-Xmx256m`, Spark `--driver-memory 1024m` + `shuffle.partitions=4`, DuckDB `memory_limit='512MB'`.

### Live `docker stats` Footprint (Post-SIGKILL Recovery, CI Run [`51965113580`](https://github.com/abosameh522/fintech-cdc-lakehouse/actions/runs/51965113580))

| Container | Image / Role | Configured `mem_limit` | Live Usage | % of Limit |
|---|---|---:|---:|---:|
| `fintech-spark-streaming` | Spark 3.5.3 Structured Streaming | `2560 MiB` (`2.5 GiB`) | **`940.8 MiB`** | `36.75%` |
| `fintech-debezium` | Debezium Connect 2.7.3 | `1024 MiB` (`1 GiB`) | **`488.6 MiB`** | `47.71%` |
| `fintech-kafka` | Apache Kafka 3.8.1 (KRaft) | `1024 MiB` (`1 GiB`) | **`370.9 MiB`** | `36.22%` |
| `fintech-iceberg-rest` | Iceberg REST Catalog 1.6.0 | `512 MiB` | **`232.4 MiB`** | `45.39%` |
| `fintech-minio` | `pgsty/silo` S3 Storage | `512 MiB` | **`159.7 MiB`** | `31.20%` |
| `fintech-postgres` | PostgreSQL 16.6 (`wal_level=logical`) | `512 MiB` | **`40.54 MiB`** | `7.92%` |
| `fintech-analytics` | Python 3.12 + DuckDB 1.2.2 + dbt 1.9.4 | `1024 MiB` (`1 GiB`) | **`5.18 MiB`** | `0.51%` |
| **Total Live Stack** | *(7 active steady-state services)* | **7,168 MiB** *(7,552 MiB incl. idle `chaos-producer`)* | **`~2.19 GiB` (`2,238.12 MiB`)** | **`31.2%` of 7-svc cap (`29.6%` of 7.38 GiB)** |

### Live `SIGKILL` Chaos Recovery Proof ([tests/test_chaos_and_recovery.py](../tests/test_chaos_and_recovery.py))
Executed unmocked in CI run [`51965113580`](https://github.com/abosameh522/fintech-cdc-lakehouse/actions/runs/51965113580) (`92 passed in 77.95s`):
- **Hard Kill**: `docker kill -s SIGKILL fintech-spark-streaming` -> `exit_code: 137` (confirmed dead while downtime traffic accumulated on Kafka).
- **Checkpoints Preserved & Advanced (No Wipe)**:
  - `transactions_silver` max offset: **`3 -> 5`**
  - `transactions_bronze_dlq` max offset: **`1 -> 2`**
- **Zero Data Loss & Zero Double-Counting** (exact `transaction_id` set equality `PG == Silver == Gold`):
  - Baseline `51` -> Pre-kill `69` -> Final **`95`** (`+44` new committed Postgres txns across pre-crash, in-flight, and downtime waves; exact total `$47,579.4100`, fees `$494.6090`).
  - Duplicates injected & absorbed: **`18`** (including **`5`** already-committed pre-crash envelopes explicitly replayed during downtime to verify cross-restart dedup).
- **Bronze & DLQ Integrity**:
  - `bronze.transactions_raw`: `66 -> 94 -> 138` (`+72` = `44` txns + `18` dupes + `10` poison pills; zero duplicate `raw_event_id`s).
  - `bronze.transactions_dlq`: `5 -> 10 -> 15` (zero duplicate `dlq_id`s; `3` of each of the 5 error codes: `INVALID_AMOUNT`, `INVALID_DECIMAL`, `INVALID_TIMESTAMP`, `MALFORMED_JSON`, `MISSING_REQUIRED_FIELD`).
- **Double-Entry Ledger & Fraud Alerts**:
  - `170` ledger entries across PG, Silver, and Gold with **`0.0000`** net imbalance everywhere.
  - Both new dedicated fraud-burst accounts (`1176869d-40c9-4f4b-8d3e-62de097f0ca9`, `c9bfa9f4-ebf4-43b1-a0c9-7090919474e6`) fired `CRITICAL` `HIGH_VELOCITY_AND_SPIKE` alerts in `gold.fct_fraud_alerts` (`>= 6` flagged txns each).
- **Post-Recovery Reconciliation ([analytics/reconcile.py](../analytics/reconcile.py))**:
  - `status: "PASS"`, `tolerance: "0.0000"`, `gross_diff: "0.0000"`, `fee_diff: "0.0000"`, zero currency x status bucket discrepancies, `ledger_imbalance: "0.0000"`.
  - Post-recovery Spark container: `health=healthy`, `oom_killed=false`, `restarts=0`.

---

## 6. What Breaks First at 100× Scale — Production Migration Path

If transaction volume grows 100× (from hundreds/min to tens of thousands of TPS, billions of rows, multi-region compliance), here is what breaks first in order and how to evolve each tier without rewriting the core data contracts:

| Failure Order | Bottleneck in Local Stack | Production Failure Mode | Production Migration Path |
|---|---|---|---|
| **1st** | Single-node `MERGE INTO` + 5s micro-batch on `local[2]` | Iceberg small-files explosion (100k+ Parquet files/week), single-driver `MERGE_LOCK` serialization contention, copy-on-write rewrite amplification on `silver.transactions`. | Move Spark to **AWS EMR / Databricks / Kubernetes Spark Operator** (or **Apache Flink** for sub-second streaming fraud); switch hot Iceberg tables to **merge-on-read (MoR)** with scheduled **compaction (`rewrite_data_files`) & snapshot expiration**; decouple fraud alerting onto its own low-latency RocksDB/Flink job writing alerts directly without scanning Silver. |
| **2nd** | Single-broker Kafka (`RF=1`) + single Debezium task (`tasks.max=1`) | Zero broker fault tolerance; single-threaded WAL decoding saturates CPU/network; unmonitored replication slot bloat fills Postgres primary disk. | Migrate to **Amazon MSK or Confluent Cloud** (multi-AZ `RF=3`, `min.insync.replicas=2`, partitions keyed on `account_id` / `transaction_id`). Run Debezium Connect on Kubernetes with **Schema Registry (Avro/Protobuf)** instead of schema-less JSON, HA connect workers, `max_slot_wal_keep_size`, and read-replica CDC (PG 16 supports logical decoding on standbys). |
| **3rd** | Single-node Silo/MinIO + single-node DuckDB file | Single disk IOPS ceiling, no multi-AZ durability, DuckDB single-writer file lock prevents concurrent BI dashboards. | **Amazon S3 / GCS / ADLS** with **AWS Glue Catalog or Apache Polaris / Tabular** (Iceberg REST with RBAC & credential vending). Serve BI queries via **Trino / ClickHouse / Snowflake / BigQuery Omni** directly on Iceberg tables; keep DuckDB for CI, local dev, and lightweight ad-hoc analytics. |
| **4th** | Co-located `iceberg_catalog` inside OLTP Postgres | Metadata commit traffic and REST queries steal connections/CPU from live payment transactions. | Isolate catalog metadata onto a dedicated HA RDS PostgreSQL (or managed Polaris/Glue) instance with connection pooling (PgBouncer). |
| **5th** | Log-based monitoring only | Silent consumer lag, creeping DLQ spikes, stale fraud alerts, and replication slot drift go unnoticed until finance reconciles at month-end. | **Observability stack**: Prometheus + Grafana + OpenTelemetry + PagerDuty tracking Debezium LSN lag, Kafka consumer group lag, Spark `processedRowsPerSecond` vs `inputRowsPerSecond`, DLQ rate per `error_code` (alert > 0.1%), Iceberg snapshot/file counts, and continuous automated reconciliation SLA alerts (failing on `!= 0.0000`). |
