# Architecture Specification

## 1. Overview & Runtime Environment

This document specifies the system architecture, pinned dependency versions, memory budget, data schemas, Iceberg-to-DuckDB snapshot resolution, and financial reconciliation invariants for the **Real-Time FinTech CDC Lakehouse & Fraud Engine**.

### Reference Runtime Environment
Tested on Ubuntu 24.04 (`x86_64`), 4 vCPUs, 16 GB RAM:
- **Docker Engine / Compose**: Docker `29.x` with Compose v2/v5
- **Python**: `3.12`
- **Java (inside Spark container)**: OpenJDK `17` (`apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`)

All end-to-end and chaos tests run directly against live `docker compose` services within a strict `< 9 GB` memory ceiling.

---

## 2. End-to-End System Architecture

```mermaid
flowchart LR
    subgraph OLTP_CHAOS["Source Layer (OLTP + Chaos)"]
        CP["Python Chaos Producer\n(Valid Txns + Fraud Bursts +\nLate Events + Dupes + Poison Pills)"]
        PG["PostgreSQL 16.6\n(wal_level=logical, pgoutput)\naccounts | merchants | transactions | ledger_entries"]
    end

    subgraph CDC_BUS["CDC & Event Bus (KRaft)"]
        DBZ["Debezium Connect 2.7.3\n(decimal.handling.mode=string)"]
        KFK["Apache Kafka 3.8.1\n(KRaft Mode — No Zookeeper)\nfintech.public.*"]
    end

    subgraph STREAMING["Streaming & Lakehouse Engine"]
        SPK["PySpark 3.5.3 Structured Streaming\n(Baked JARs, local[2], Checkpoints)\nParse -> Validate -> Watermark/Dedup -> MERGE"]
        ICE["Iceberg REST Catalog 1.6.0\n(Postgres JDBC Backend)"]
        MINIO["Silo / MinIO S3 Storage\n(pgsty/silo)\ns3://warehouse/"]
    end

    subgraph LAKEHOUSE_TABLES["Apache Iceberg Tables on MinIO"]
        BRZ["Bronze Layer\nbronze.transactions_raw\nbronze.transactions_dlq"]
        SLV["Silver Layer (Deduplicated)\nsilver.accounts | silver.merchants\nsilver.transactions | silver.ledger_entries\nsilver.fraud_alerts (5m/1m Sliding Window)"]
    end

    subgraph ANALYTICS["Analytics & Financial Governance"]
        RES["Iceberg REST Metadata Resolver\n(Atomic metadata-location -> DuckDB Views)"]
        DBT["dbt-core + dbt-duckdb\nGold Star Schema\ndim_account | dim_merchant | dim_date\nfct_transactions | fct_ledger_summary | fct_fraud_alerts"]
        REC["Financial Reconciliation Gate\n(Python Decimal(18,4) Zero-Variance Check)"]
    end

    CP -->|"ACID Valid Txns,\nLate Valid Events,\nFraud Bursts"| PG
    CP -->|"Duplicate Webhooks &\nMalformed JSON Poison Pills"| KFK
    PG -->|"WAL Logical Replication\n(pgoutput)"| DBZ
    DBZ -->|"JSON Envelopes\n(Exact Decimal Strings)"| KFK
    KFK --> SPK
    SPK -->|"Catalog Commits"| ICE
    SPK -->|"Parquet + Iceberg Metadata"| MINIO
    ICE -.->|"Metadata Pointer"| MINIO
    SPK --> BRZ
    SPK --> SLV
    ICE -->|"GET /v1/namespaces/.../tables/..."| RES
    MINIO -->|"iceberg_scan(metadata_location)"| DBT
    RES --> DBT
    PG -->|"Source Totals (NUMERIC 18,4)"| REC
    DBT -->|"Gold Totals (DECIMAL 18,4)"| REC
```

### Architectural Design Decisions (Key Trade-Offs)
1. **Exact Financial Precision Everywhere**:
   - PostgreSQL uses `NUMERIC(18, 4)`.
   - Debezium sets `"decimal.handling.mode": "string"` so monetary values are serialized as exact decimal strings (never IEEE-754 doubles and avoiding Avro/Schema Registry overhead).
   - PySpark parses monetary strings directly into `DecimalType(18, 4)`.
   - DuckDB / dbt models enforce `DECIMAL(18, 4)`.
   - Python producer, tests, and reconciliation use `decimal.Decimal` exclusively.
2. **Chaos Injection vs. Zero-Variance Financial Reconciliation**:
   - **Valid transactions**, **late-arriving valid transactions** (backdated 2–4 minutes, within the 10-minute watermark), and **fraud velocity bursts** are committed to PostgreSQL inside ACID transactions (paired with balanced double-entry `ledger_entries`).
   - **Duplicate webhooks** (exact copies of committed Debezium transaction envelopes with matching `transaction_id`) and **malformed JSON / invalid domain poison pills** are published directly to Kafka `fintech.public.transactions`.
   - Spark routes poison pills to `lakehouse.bronze.transactions_dlq` without crashing and eliminates duplicate webhooks via streaming `withWatermark` + `dropDuplicates` AND idempotent Iceberg `MERGE INTO`, preserving **exact `0.0000` variance** between PostgreSQL and Gold.
3. **Real-Time Sliding-Window Fraud Velocity Engine (Avoiding Spark 3.5 Multi-Stateful Update Mode Failure)**:
   - Apache Spark 3.5 forbids chaining two stateful streaming operators (`dropDuplicates` + windowed `groupBy`) in `update` output mode.
   - Instead, `transactions_silver` applies `.withWatermark("event_time", "10 minutes").dropDuplicates(["transaction_id"])`, commits deduplicated rows via `MERGE INTO lakehouse.silver.transactions`, and immediately evaluates the 5-minute sliding window (1-minute slide) over affected `account_id`s in `lakehouse.silver.transactions` inside the same `foreachBatch`, upserting triggered alerts via `MERGE INTO lakehouse.silver.fraud_alerts`.
   - This guarantees sub-10-second alert latency, exact deduplicated counts and `DECIMAL(18, 4)` totals, full idempotency across `SIGKILL` crash replays, and lower JVM state memory.
4. **POSIX Atomic Checkpoints + S3 Iceberg Data**:
   - Iceberg data and metadata reside in MinIO (`s3://warehouse/`) via `S3FileIO` (`iceberg-aws-bundle:1.6.1`).
   - Spark Structured Streaming checkpoints reside on a persistent Docker named volume (`spark_checkpoints:/opt/spark/checkpoints`), providing fast POSIX atomic renames during crash/restart recovery without adding a 270 MB Hadoop-AWS v1 JAR.
5. **No Runtime JAR or Extension Downloads**:
   - All 6 required Spark/Kafka/Iceberg/AWS JARs are baked into `/opt/spark/jars/` in `docker/spark/Dockerfile`.
   - DuckDB's `httpfs`, `avro`, and `iceberg` extensions are pre-installed during `docker/analytics/Dockerfile` build.

---

## 3. Pinned Mutually Compatible Versions Matrix

| Component | Artifact / Image | Pinned Version | Notes & Compatibility |
|---|---|---|---|
| **PostgreSQL** | `postgres` | `16.6-alpine` | Logical replication (`wal_level=logical`), built-in `pgoutput` |
| **Apache Kafka** | `apache/kafka` | `3.8.1` | Official Apache image, KRaft mode (NO Zookeeper) |
| **Debezium Connect** | `quay.io/debezium/connect` | `2.7.3.Final` | Postgres 16 + Kafka 3.8 compatible, `pgoutput` plugin |
| **MinIO Server (Silo fork)** | `pgsty/silo` | `RELEASE.2026-12-16T00-00-00Z` | Drop-in MinIO-compatible S3 API & console (`minio/minio` removed from Docker Hub Sept 2026; `quay.io/minio/*` requires auth) |
| **MinIO Client (mcli/mc fork)** | `pgsty/mc` | `RELEASE.2026-12-16T00-00-00Z` | One-shot bucket provisioning (`warehouse`); replaces removed `minio/mc` |
| **Iceberg REST Catalog** | `tabulario/iceberg-rest` | `1.6.0` | Postgres JDBC backend (`iceberg_catalog` DB) + MinIO `S3FileIO` |
| **Apache Spark (Base)** | `apache/spark` | `3.5.3-scala2.12-java17-python3-ubuntu` | Scala 2.12, Java 17, Python 3, PySpark 3.5.3 |
| **JAR: Iceberg Runtime** | `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12` | `1.6.1` | Matches Spark 3.5 + Scala 2.12 + Iceberg REST 1.6 |
| **JAR: Iceberg AWS Bundle** | `org.apache.iceberg:iceberg-aws-bundle` | `1.6.1` | AWS SDK v2 for `S3FileIO` (MinIO) |
| **JAR: Spark Kafka SQL** | `org.apache.spark:spark-sql-kafka-0-10_2.12` | `3.5.3` | Exact match to Spark 3.5.3 |
| **JAR: Spark Kafka Token** | `org.apache.spark:spark-token-provider-kafka-0-10_2.12` | `3.5.3` | Required companion for `spark-sql-kafka-0-10` |
| **JAR: Kafka Clients** | `org.apache.kafka:kafka-clients` | `3.5.1` | Compile-time Kafka client version for Spark 3.5.3 |
| **JAR: Commons Pool2** | `org.apache.commons:commons-pool2` | `2.11.1` | Required by Spark Kafka consumer pool |
| **Python Runtime** | `python` | `3.12-slim` | Producer, analytics, reconciliation, and pytest |
| **DuckDB** | `duckdb` (PyPI) | `1.2.2` | Compatible with `dbt-duckdb==1.9.3` + Iceberg v2 `iceberg_scan` |
| **dbt Core** | `dbt-core` (PyPI) | `1.9.4` | SQL transformations & schema/data tests |
| **dbt DuckDB Adapter** | `dbt-duckdb` (PyPI) | `1.9.3` | Matches `dbt-core 1.9.x` and `duckdb 1.2.x` |
| **PostgreSQL Driver** | `psycopg2-binary` (PyPI) | `2.9.10` | Python producer + reconciliation queries |
| **Kafka Python Client** | `kafka-python-ng` (PyPI) | `2.2.3` | Python 3.12 compatible fork of `kafka-python` |
| **Testing Framework** | `pytest` (PyPI) | `8.3.5` | Unit, E2E, and Chaos recovery test suite |

---

## 4. Docker RAM Budget Table (< 9 GB Hard Ceiling on 16 GB Host)

Every service in `docker-compose.yml` MUST enforce `mem_limit` and include a `healthcheck` (except one-shot `minio-init`, which runs once and exits with status `0`).

| Service | Container Name | `mem_limit` | `mem_reservation` | Runtime Memory Tuning | Healthcheck Command |
|---|---|---:|---:|---|---|
| `postgres` | `fintech-postgres` | `512m` | `256m` | `shared_buffers=128MB`, `work_mem=8MB`, `max_connections=60` | `pg_isready -U fintech -d fintech_oltp` |
| `kafka` | `fintech-kafka` | `1024m` | `512m` | `KAFKA_HEAP_OPTS="-Xms384m -Xmx512m"` | `/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092` |
| `debezium` | `fintech-debezium` | `1024m` | `512m` | `HEAP_OPTS="-Xms384m -Xmx512m"` | `curl -sf http://localhost:8083/connectors` |
| `minio` | `fintech-minio` | `512m` | `256m` | Single-node FS backend | `curl -sf http://localhost:9000/minio/health/live` |
| `minio-init` | `fintech-minio-init` | `128m` | `64m` | One-shot (`restart: "no"`) — exits after bucket creation | N/A (init job; `condition: service_completed_successfully`) |
| `iceberg-rest` | `fintech-iceberg-rest` | `512m` | `256m` | `JAVA_TOOL_OPTIONS="-Xms128m -Xmx256m"` | Portable `curl` / `wget` / bash `/dev/tcp/127.0.0.1/8181` HTTP 200 on `/v1/config` |
| `spark-streaming` | `fintech-spark-streaming` | `2560m` | `1024m` | `--master local[2] --driver-memory 1024m`, `spark.sql.shuffle.partitions=4` | `curl -sf http://localhost:4040/api/v1/applications` |
| `chaos-producer` | `fintech-chaos-producer` | `384m` | `128m` | Lightweight Python 3.12 process | `python3 -c "import psycopg2, kafka"` |
| `analytics` | `fintech-analytics` | `1024m` | `256m` | DuckDB `memory_limit='512MB'`, `threads=2` | `python3 -c "import duckdb, dbt"` |
| **Total Steady-State** | *(8 active services)* | **7,552m (7.38 GiB)** | **3,072m (3.00 GiB)** | **Strictly under 9.0 GB ceiling** | All 8 active services monitored |
| **Peak w/ Init** | *(incl. `minio-init`)* | **7,680m (7.50 GiB)** | **3,136m (3.06 GiB)** | Leaves > 8 GiB headroom for OS & Docker | — |

---

## 5. Exact Data Schemas (All Layers)

### 5.1 OLTP Source Layer (`PostgreSQL 16` — DB: `fintech_oltp`, Schema: `public`)
All 4 tables MUST have `ALTER TABLE ... REPLICA IDENTITY FULL;`. A second database `iceberg_catalog` is created in the same Postgres instance for Iceberg REST Catalog JDBC metadata persistence.

#### `public.accounts`
| Column | Type | Constraints |
|---|---|---|
| `account_id` | `UUID` | `PRIMARY KEY` |
| `customer_id` | `UUID` | `NOT NULL` |
| `account_number` | `VARCHAR(32)` | `NOT NULL UNIQUE` |
| `account_type` | `VARCHAR(20)` | `NOT NULL CHECK (account_type IN ('CHECKING', 'SAVINGS', 'CREDIT', 'MERCHANT_SETTLEMENT'))` |
| `currency` | `CHAR(3)` | `NOT NULL DEFAULT 'USD'` |
| `status` | `VARCHAR(20)` | `NOT NULL CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED'))` |
| `credit_limit` | `NUMERIC(18, 4)` | `NOT NULL DEFAULT 0.0000 CHECK (credit_limit >= 0)` |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

#### `public.merchants`
| Column | Type | Constraints |
|---|---|---|
| `merchant_id` | `UUID` | `PRIMARY KEY` |
| `merchant_name` | `VARCHAR(120)` | `NOT NULL` |
| `mcc_code` | `CHAR(4)` | `NOT NULL` |
| `country_code` | `CHAR(2)` | `NOT NULL DEFAULT 'US'` |
| `risk_tier` | `VARCHAR(16)` | `NOT NULL CHECK (risk_tier IN ('LOW', 'MEDIUM', 'HIGH'))` |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

#### `public.transactions`
| Column | Type | Constraints |
|---|---|---|
| `transaction_id` | `UUID` | `PRIMARY KEY` |
| `account_id` | `UUID` | `NOT NULL REFERENCES public.accounts(account_id)` |
| `merchant_id` | `UUID` | `NOT NULL REFERENCES public.merchants(merchant_id)` |
| `transaction_type` | `VARCHAR(20)` | `NOT NULL CHECK (transaction_type IN ('PURCHASE', 'REFUND', 'TRANSFER', 'WITHDRAWAL', 'DEPOSIT'))` |
| `status` | `VARCHAR(20)` | `NOT NULL CHECK (status IN ('COMPLETED', 'PENDING', 'DECLINED', 'REVERSED'))` |
| `amount` | `NUMERIC(18, 4)` | `NOT NULL CHECK (amount > 0)` |
| `fee_amount` | `NUMERIC(18, 4)` | `NOT NULL DEFAULT 0.0000 CHECK (fee_amount >= 0)` |
| `currency` | `CHAR(3)` | `NOT NULL DEFAULT 'USD'` |
| `event_time` | `TIMESTAMPTZ` | `NOT NULL` |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

#### `public.ledger_entries`
Every `COMPLETED` transaction inserts exactly **2 balanced rows** (1 `DEBIT` + 1 `CREDIT` of equal `amount`) within the same PostgreSQL transaction.
| Column | Type | Constraints |
|---|---|---|
| `ledger_entry_id` | `UUID` | `PRIMARY KEY` |
| `transaction_id` | `UUID` | `NOT NULL REFERENCES public.transactions(transaction_id)` |
| `account_id` | `UUID` | `NOT NULL REFERENCES public.accounts(account_id)` |
| `entry_type` | `VARCHAR(10)` | `NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT'))` |
| `amount` | `NUMERIC(18, 4)` | `NOT NULL CHECK (amount > 0)` |
| `currency` | `CHAR(3)` | `NOT NULL DEFAULT 'USD'` |
| `event_time` | `TIMESTAMPTZ` | `NOT NULL` |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` |

---

### 5.2 Bronze Layer (`Apache Iceberg` — Catalog `lakehouse`, Namespace `bronze`)

#### `lakehouse.bronze.transactions_raw` *(Partitioned by `days(ingested_at)`)*
| Column | Iceberg / Spark Type | Description |
|---|---|---|
| `raw_event_id` | `STRING NOT NULL` | Deterministic `sha2(concat_ws('|', kafka_topic, kafka_partition, kafka_offset), 256)` |
| `kafka_topic` | `STRING NOT NULL` | Source Kafka topic |
| `kafka_partition` | `INT NOT NULL` | Source Kafka partition |
| `kafka_offset` | `BIGINT NOT NULL` | Source Kafka offset |
| `kafka_timestamp` | `TIMESTAMP` | Broker timestamp |
| `cdc_op` | `STRING` | Debezium op (`c`, `r`, `u`, `d`) or `null` if malformed |
| `cdc_ts_ms` | `BIGINT` | Debezium event timestamp in ms |
| `raw_value` | `STRING` | Raw UTF-8 Kafka payload |
| `ingested_at` | `TIMESTAMP NOT NULL` | UTC ingestion timestamp |

#### `lakehouse.bronze.transactions_dlq` *(Dead Letter Queue — Partitioned by `days(ingested_at)`)*
| Column | Iceberg / Spark Type | Description |
|---|---|---|
| `dlq_id` | `STRING NOT NULL` | Deterministic `sha2(concat_ws('|', kafka_topic, kafka_partition, kafka_offset), 256)` |
| `kafka_topic` | `STRING NOT NULL` | Source Kafka topic |
| `kafka_partition` | `INT NOT NULL` | Source Kafka partition |
| `kafka_offset` | `BIGINT NOT NULL` | Source Kafka offset |
| `kafka_timestamp` | `TIMESTAMP` | Broker timestamp |
| `raw_payload` | `STRING` | Raw malformed/invalid Kafka message |
| `error_code` | `STRING NOT NULL` | `MALFORMED_JSON`, `MISSING_REQUIRED_FIELD`, `INVALID_DECIMAL`, `INVALID_AMOUNT`, `INVALID_TIMESTAMP` |
| `error_message` | `STRING NOT NULL` | Human-readable diagnostic reason |
| `ingested_at` | `TIMESTAMP NOT NULL` | UTC DLQ routing timestamp |

---

### 5.3 Silver Layer (`Apache Iceberg` — Catalog `lakehouse`, Namespace `silver`)
All Silver tables are updated via idempotent Iceberg `MERGE INTO` inside `foreachBatch`.

#### `lakehouse.silver.accounts` *(MERGE key: `account_id`)*
| Column | Iceberg / Spark Type |
|---|---|
| `account_id` | `STRING NOT NULL` |
| `customer_id` | `STRING NOT NULL` |
| `account_number` | `STRING NOT NULL` |
| `account_type` | `STRING NOT NULL` |
| `currency` | `STRING NOT NULL` |
| `status` | `STRING NOT NULL` |
| `credit_limit` | `DECIMAL(18, 4) NOT NULL` |
| `created_at` | `TIMESTAMP NOT NULL` |
| `updated_at` | `TIMESTAMP NOT NULL` |
| `cdc_op` | `STRING NOT NULL` |
| `cdc_ts_ms` | `BIGINT` |
| `processed_at` | `TIMESTAMP NOT NULL` |

#### `lakehouse.silver.merchants` *(MERGE key: `merchant_id`)*
| Column | Iceberg / Spark Type |
|---|---|
| `merchant_id` | `STRING NOT NULL` |
| `merchant_name` | `STRING NOT NULL` |
| `mcc_code` | `STRING NOT NULL` |
| `country_code` | `STRING NOT NULL` |
| `risk_tier` | `STRING NOT NULL` |
| `created_at` | `TIMESTAMP NOT NULL` |
| `updated_at` | `TIMESTAMP NOT NULL` |
| `cdc_op` | `STRING NOT NULL` |
| `cdc_ts_ms` | `BIGINT` |
| `processed_at` | `TIMESTAMP NOT NULL` |

#### `lakehouse.silver.transactions` *(Partitioned by `days(event_time)`, Watermark: `10 minutes`, MERGE key: `transaction_id`)*
| Column | Iceberg / Spark Type |
|---|---|
| `transaction_id` | `STRING NOT NULL` |
| `account_id` | `STRING NOT NULL` |
| `merchant_id` | `STRING NOT NULL` |
| `transaction_type` | `STRING NOT NULL` |
| `status` | `STRING NOT NULL` |
| `amount` | `DECIMAL(18, 4) NOT NULL` |
| `fee_amount` | `DECIMAL(18, 4) NOT NULL` |
| `currency` | `STRING NOT NULL` |
| `event_time` | `TIMESTAMP NOT NULL` |
| `created_at` | `TIMESTAMP NOT NULL` |
| `updated_at` | `TIMESTAMP NOT NULL` |
| `cdc_op` | `STRING NOT NULL` |
| `cdc_ts_ms` | `BIGINT` |
| `processed_at` | `TIMESTAMP NOT NULL` |

#### `lakehouse.silver.ledger_entries` *(Partitioned by `days(event_time)`, Watermark: `10 minutes`, MERGE key: `ledger_entry_id`)*
| Column | Iceberg / Spark Type |
|---|---|
| `ledger_entry_id` | `STRING NOT NULL` |
| `transaction_id` | `STRING NOT NULL` |
| `account_id` | `STRING NOT NULL` |
| `entry_type` | `STRING NOT NULL` |
| `amount` | `DECIMAL(18, 4) NOT NULL` |
| `currency` | `STRING NOT NULL` |
| `event_time` | `TIMESTAMP NOT NULL` |
| `created_at` | `TIMESTAMP NOT NULL` |
| `cdc_op` | `STRING NOT NULL` |
| `processed_at` | `TIMESTAMP NOT NULL` |

#### `lakehouse.silver.fraud_alerts` *(Partitioned by `days(window_start)`, MERGE key: `alert_id`)*
Sliding window specification: **5-minute window, 1-minute slide**, evaluated per `account_id` over deduplicated `lakehouse.silver.transactions`.
- `HIGH_VELOCITY`: `txn_count >= 5`
- `AMOUNT_SPIKE`: `window_total_amount >= 5000.0000` OR `max_single_amount >= 3000.0000`
- `HIGH_VELOCITY_AND_SPIKE`: Both conditions met (`CRITICAL` severity)

| Column | Iceberg / Spark Type | Description |
|---|---|---|
| `alert_id` | `STRING NOT NULL` | `sha2(concat_ws('|', account_id, date_format(window_start, 'yyyy-MM-dd HH:mm:ss'), date_format(window_end, 'yyyy-MM-dd HH:mm:ss')), 256)` |
| `account_id` | `STRING NOT NULL` | Flagged account UUID |
| `window_start` | `TIMESTAMP NOT NULL` | Sliding window start (UTC) |
| `window_end` | `TIMESTAMP NOT NULL` | Sliding window end (UTC) |
| `txn_count` | `BIGINT NOT NULL` | Exact deduplicated txn count in window |
| `window_total_amount` | `DECIMAL(18, 4) NOT NULL` | Exact sum of `amount` in window |
| `max_single_amount` | `DECIMAL(18, 4) NOT NULL` | Maximum single transaction `amount` in window |
| `alert_type` | `STRING NOT NULL` | `HIGH_VELOCITY`, `AMOUNT_SPIKE`, or `HIGH_VELOCITY_AND_SPIKE` |
| `severity` | `STRING NOT NULL` | `MEDIUM` (`HIGH_VELOCITY`), `HIGH` (`AMOUNT_SPIKE`), `CRITICAL` (`HIGH_VELOCITY_AND_SPIKE`) |
| `detected_at` | `TIMESTAMP NOT NULL` | UTC detection timestamp |

---

### 5.4 Gold Star Schema (`dbt-duckdb` — Database: `/app/data/fintech_gold.duckdb`, Schema: `gold`)

| Model | Grain | Key Columns & Types |
|---|---|---|
| `gold.dim_account` | 1 row per `account_id` | `account_key VARCHAR`, `account_id VARCHAR`, `customer_id VARCHAR`, `account_number VARCHAR`, `account_type VARCHAR`, `currency VARCHAR`, `status VARCHAR`, `credit_limit DECIMAL(18,4)`, `created_at TIMESTAMP`, `updated_at TIMESTAMP` |
| `gold.dim_merchant` | 1 row per `merchant_id` | `merchant_key VARCHAR`, `merchant_id VARCHAR`, `merchant_name VARCHAR`, `mcc_code VARCHAR`, `country_code VARCHAR`, `risk_tier VARCHAR`, `created_at TIMESTAMP`, `updated_at TIMESTAMP` |
| `gold.dim_date` | 1 row per calendar day | `date_key INTEGER` (`YYYYMMDD`), `full_date DATE`, `year INTEGER`, `quarter INTEGER`, `month INTEGER`, `day INTEGER`, `day_of_week INTEGER`, `is_weekend BOOLEAN` |
| `gold.fct_transactions` | 1 row per `transaction_id` | `transaction_id VARCHAR`, `account_key VARCHAR`, `merchant_key VARCHAR`, `date_key INTEGER`, `account_id VARCHAR`, `merchant_id VARCHAR`, `transaction_type VARCHAR`, `status VARCHAR`, `amount DECIMAL(18,4)`, `fee_amount DECIMAL(18,4)`, `net_amount DECIMAL(18,4)`, `currency VARCHAR`, `event_time TIMESTAMP`, `is_fraud_flagged BOOLEAN` |
| `gold.fct_ledger_summary` | 1 row per `(date_key, account_id, currency)` | `date_key INTEGER`, `account_key VARCHAR`, `account_id VARCHAR`, `currency VARCHAR`, `total_debit DECIMAL(18,4)`, `total_credit DECIMAL(18,4)`, `net_ledger_delta DECIMAL(18,4)`, `entry_count BIGINT` |
| `gold.fct_fraud_alerts` | 1 row per `alert_id` | `alert_id VARCHAR`, `account_key VARCHAR`, `account_id VARCHAR`, `window_start TIMESTAMP`, `window_end TIMESTAMP`, `txn_count BIGINT`, `window_total_amount DECIMAL(18,4)`, `max_single_amount DECIMAL(18,4)`, `alert_type VARCHAR`, `severity VARCHAR`, `detected_at TIMESTAMP` |

---

## 6. Iceberg <-> DuckDB Read Setup (REST Catalog Snapshot Bridge)

### Why Direct Directory Scanning Fails with Iceberg REST Catalog
Apache Iceberg's `HadoopCatalog` writes a `metadata/version-hint.text` pointer file on disk/S3, which DuckDB's `iceberg_scan('s3://warehouse/silver/transactions')` looks for by default. However, **Iceberg REST Catalog** (`tabulario/iceberg-rest` + JDBC) stores the current metadata pointer atomically in PostgreSQL and **does NOT write `version-hint.text`** to S3.

### Production-Grade Resolution Pattern (`analytics/resolve_iceberg_views.py`)
Before every `dbt run` / `dbt test`, the resolver queries the Iceberg REST Catalog HTTP API for the atomic current `metadata-location` of each table and binds it to a DuckDB view inside schema `iceberg_src`:

1. **Fetch Atomic Snapshot Location from REST Catalog**:
   ```http
   GET http://iceberg-rest:8181/v1/namespaces/{namespace}/tables/{table}
   ```
   Extract JSON field `metadata-location` (e.g., `s3://warehouse/silver/transactions/metadata/00004-f82a....metadata.json`).

2. **Configure DuckDB S3 Secret for MinIO**:
   ```sql
   LOAD httpfs;
   LOAD avro;
   LOAD iceberg;
   CREATE OR REPLACE PERSISTENT SECRET minio_s3 (
       TYPE S3,
       KEY_ID 'admin',
       SECRET 'password123',
       REGION 'us-east-1',
       ENDPOINT 'minio:9000',
       USE_SSL false,
       URL_STYLE 'path'
   );
   ```

3. **Bind Exact Snapshot Views (`iceberg_src.*`)**:
   ```sql
   CREATE SCHEMA IF NOT EXISTS iceberg_src;
   CREATE OR REPLACE VIEW iceberg_src.silver_transactions AS
   SELECT * FROM iceberg_scan(
       's3://warehouse/silver/transactions/metadata/00004-....metadata.json'
   );
   ```
   *(Repeated for `silver.accounts`, `silver.merchants`, `silver.ledger_entries`, `silver.fraud_alerts`, and `bronze.transactions_dlq`. Omit `allow_moved_paths = true` when scanning an explicit `.metadata.json` URI in DuckDB 1.2.2, because DuckDB otherwise appends `/metadata/snap-*.avro` to the `.metadata.json` filename. Also pre-install and load the `avro` extension alongside `httpfs` and `iceberg`.)*

4. **Execute `dbt run && dbt test`**:
   - `dbt` models reference `{{ source('iceberg_src', 'silver_transactions') }}` cleanly in SQL.
   - DuckDB reads exact Iceberg v2 Parquet files + delete/merge state with native `DECIMAL(18, 4)` preservation and zero `version-hint.text` errors.

---

## 7. Financial Reconciliation Gate Specification

`analytics/reconcile.py` executes after `dbt run` and verifies **zero variance** between PostgreSQL (`fintech_oltp`) and DuckDB (`gold.*`) using `decimal.Decimal`:

| Check # | Invariant | Formula | Failure Condition |
|---|---|---|---|
| 1 | Transaction Count Parity | `pg_txn_count - gold_txn_count` | `!= 0` |
| 2 | Gross Amount Parity | `SUM(pg.transactions.amount) - SUM(gold.fct_transactions.amount)` | `!= Decimal('0.0000')` |
| 3 | Fee Amount Parity | `SUM(pg.transactions.fee_amount) - SUM(gold.fct_transactions.fee_amount)` | `!= Decimal('0.0000')` |
| 4 | Currency x Status Breakdown | Per `(currency, status)` group amount & count diff | Any bucket `!= Decimal('0.0000')` or count `!= 0` |
| 5 | Double-Entry Ledger Balance | `SUM(debit) - SUM(credit)` in Postgres AND Gold + ledger count parity | Any imbalance `!= Decimal('0.0000')` or count `!= 0` |

Any violation logs the full discrepancy breakdown and exits with **exit code `1`**.
