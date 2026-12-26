# Real-Time FinTech CDC Lakehouse & Fraud Engine

[![E2E & Chaos Verification](https://github.com/abosameh522/fintech-cdc-lakehouse/actions/workflows/e2e-chaos.yml/badge.svg)](https://github.com/abosameh522/fintech-cdc-lakehouse/actions/workflows/e2e-chaos.yml)
[![CI — Validate, Unit Tests & Docker Smoke](https://github.com/abosameh522/fintech-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/abosameh522/fintech-cdc-lakehouse/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Apache Iceberg v2](https://img.shields.io/badge/Apache%20Iceberg-v2-1E88E5)
![PySpark 3.5.3](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![DuckDB 1.2.2](https://img.shields.io/badge/DuckDB-1.2.2-FFF000?logo=duckdb&logoColor=black)
![dbt 1.9.4](https://img.shields.io/badge/dbt-1.9.4-FF694B?logo=dbt&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

An end-to-end FinTech Change Data Capture (CDC) Lakehouse built with PostgreSQL 16 logical replication, Debezium, Apache Kafka (KRaft), PySpark Structured Streaming, Apache Iceberg v2, DuckDB, and dbt.

The pipeline enforces fixed-point `DECIMAL(18, 4)` arithmetic across every layer, routes malformed Kafka payloads to a Dead Letter Queue without halting ingestion, computes 5-minute sliding-window fraud velocity alerts in real time, and gates Gold analytics tables with a zero-variance (`0.0000`) financial reconciliation check — all running locally in Docker Compose at **`~2.19 GiB` live RAM** and tested against live `SIGKILL` container crashes.

---

## Architecture

```mermaid
flowchart LR
    subgraph OLTP_CHAOS["Source Layer (OLTP + Chaos)"]
        CP["Python Chaos Producer\n(Valid Txns • Late Events •\nFraud Bursts • Dupes • Poison Pills)"]
        PG["PostgreSQL 16.6\n(wal_level=logical, pgoutput)\naccounts • merchants •\ntransactions • ledger_entries"]
    end

    subgraph CDC_BUS["CDC & Event Bus (KRaft)"]
        DBZ["Debezium Connect 2.7.3\n(decimal.handling.mode=string)"]
        KFK["Apache Kafka 3.8.1\n(KRaft — No Zookeeper)\nfintech.public.*"]
    end

    subgraph STREAMING["Streaming & Lakehouse Engine"]
        SPK["PySpark 3.5.3 Streaming\n(Baked JARs • local[2] • Checkpoints)\nParse -> Validate -> Dedup -> MERGE"]
        ICE["Iceberg REST Catalog 1.6.0\n(Postgres JDBC Backend)"]
        SILO["Silo / MinIO S3 Storage\n(pgsty/silo)\ns3://warehouse/"]
    end

    subgraph TABLES["Apache Iceberg v2 Tables"]
        BRZ["Bronze Layer\ntransactions_raw\ntransactions_dlq"]
        SLV["Silver Layer (Idempotent MERGE)\naccounts • merchants • transactions\nledger_entries • fraud_alerts (5m/1m)"]
    end

    subgraph ANALYTICS["Analytics & Financial Governance"]
        RES["Iceberg REST Snapshot Bridge\n(atomic metadata-location -> DuckDB)"]
        DBT["dbt-core 1.9.4 + DuckDB 1.2.2\nGold Star Schema\ndim_account • dim_merchant • dim_date\nfct_transactions • fct_ledger_summary\nfct_fraud_alerts"]
        REC["Reconciliation Gate\n(Python Decimal • 0.0000 tolerance)"]
    end

    CP -->|"ACID Valid, Late & Fraud Burst Txns"| PG
    CP -->|"Duplicate Webhooks &\nMalformed JSON Poison Pills"| KFK
    PG -->|"WAL Logical Replication (pgoutput)"| DBZ
    DBZ -->|"JSON Envelopes (Exact Decimal Strings)"| KFK
    KFK --> SPK
    SPK -->|"Atomic Commits"| ICE
    SPK -->|"Parquet + Metadata"| SILO
    ICE -.->|"metadata-location"| SILO
    SPK --> BRZ
    SPK --> SLV
    ICE -->|"GET /v1/namespaces/.../tables/..."| RES
    SILO -->|"iceberg_scan(.metadata.json)"| DBT
    RES --> DBT
    PG -->|"Source Totals NUMERIC(18,4)"| REC
    DBT -->|"Gold Totals DECIMAL(18,4)"| REC
```

### Key Design Properties
- **Exact Financial Precision**: `NUMERIC(18, 4)` (PostgreSQL) -> `"decimal.handling.mode": "string"` (Debezium) -> `DecimalType(18, 4)` (Spark/Iceberg) -> `DECIMAL(18, 4)` (DuckDB/dbt) -> `decimal.Decimal` (Python). No `FLOAT` or `DOUBLE` columns anywhere.
- **Zero-Variance Reconciliation**: [`analytics/reconcile.py`](analytics/reconcile.py) exits with code `1` on even a `0.0001` discrepancy or 1-row mismatch across transaction counts, gross amounts, fees, currency × status breakdowns, and double-entry ledger balance.
- **Dead Letter Queue Isolation**: Truncated/malformed JSON, missing required fields, non-numeric decimals, non-positive amounts, and invalid timestamps route idempotently to `lakehouse.bronze.transactions_dlq` without crashing the streaming job.
- **Real-Time Fraud Velocity Engine**: 5-minute sliding window (1-minute slide) evaluated inside `foreachBatch` against deduplicated `silver.transactions`, avoiding Spark 3.5's multi-stateful `update` mode restriction while emitting `HIGH_VELOCITY`, `AMOUNT_SPIKE`, and `HIGH_VELOCITY_AND_SPIKE` (`CRITICAL`) alerts.
- **Reproducible Offline Assets**: All 6 Spark/Kafka/Iceberg/AWS JARs are baked into `/opt/spark/jars/` at image build time; DuckDB `httpfs`, `avro`, and `iceberg` extensions are pre-installed in the analytics image.

---

## Verified Benchmarks & Chaos Test Results

Measured live against Docker Compose on GitHub Actions (`ubuntu-latest`, run [`51965113580`](https://github.com/abosameh522/fintech-cdc-lakehouse/actions/runs/51965113580)):

| Check | Measured Result |
|---|---|
| **Pytest Suite** | `92 passed` in `77.95s` (`88` offline unit + `3` live E2E + `1` live `SIGKILL` crash/recovery) |
| **dbt Build & Tests** | `dbt run`: `11 / 11 PASS` · `dbt test`: `87 / 87 PASS` (`0` warnings, `0` errors) |
| **Mid-Stream `SIGKILL` Crash** | `docker kill -s SIGKILL fintech-spark-streaming` -> `exit_code: 137`; recovered healthy (`oom_killed=false`, `restarts=0`) |
| **Checkpoint Preservation** | `transactions_silver` max offset `3 -> 5` · `transactions_bronze_dlq` max offset `1 -> 2` (no wipe) |
| **Zero Loss / Zero Double-Counting** | Exact `transaction_id` set equality `PG == Silver == Gold == 95` (`51` baseline -> `69` pre-kill -> `95` final) |
| **Duplicate Absorption** | `18` duplicates absorbed (including `5` already-committed pre-crash transactions replayed during downtime) |
| **DLQ Integrity** | `15` DLQ rows (`0` dupes): `3` each of `MALFORMED_JSON`, `MISSING_REQUIRED_FIELD`, `INVALID_DECIMAL`, `INVALID_AMOUNT`, `INVALID_TIMESTAMP` |
| **Financial Reconciliation** | `PASS` · Gross `$47,579.4100` (`diff = 0.0000`) · Fees `$494.6090` (`diff = 0.0000`) · All currency × status buckets exact |
| **Double-Entry Ledger** | `170` entries across PG, Silver & Gold · Net imbalance `0.0000` |
| **Fraud Alerts** | Both new burst accounts triggered `CRITICAL` `HIGH_VELOCITY_AND_SPIKE` alerts in `gold.fct_fraud_alerts` (`>= 6` flagged txns each) |
| **Live Memory Footprint** | `~2.19 GiB` (`2,238.12 MiB`) across all 7 active services (`7.38 GiB` steady-state limit, strictly under `9 GB` cap) |

### Container Memory Snapshot (`docker stats`)
| Container | Live Usage | Configured Limit | % Used |
|---|---:|---:|---:|
| `fintech-spark-streaming` | `940.8 MiB` | `2.5 GiB` | `36.75%` |
| `fintech-debezium` | `488.6 MiB` | `1.0 GiB` | `47.71%` |
| `fintech-kafka` (KRaft) | `370.9 MiB` | `1.0 GiB` | `36.22%` |
| `fintech-iceberg-rest` | `232.4 MiB` | `512 MiB` | `45.39%` |
| `fintech-minio` (`pgsty/silo`) | `159.7 MiB` | `512 MiB` | `31.20%` |
| `fintech-postgres` | `40.54 MiB` | `512 MiB` | `7.92%` |
| `fintech-analytics` | `5.18 MiB` | `1.0 GiB` | `0.51%` |
| **Total** | **`~2.19 GiB`** | **`7.0 GiB`** | **`31.2%`** |

---

## Quickstart

**Prerequisites**: Docker Engine with Compose v2+, `make`, and Python `3.12` (for running host-side E2E and chaos tests).

```bash
# 1. Validate docker-compose.yml, RAM budget (< 9 GB), healthchecks & KRaft mode
make validate-compose

# 2. Build custom images & start the full stack (waits until all services are healthy)
make up

# 3. Register the Debezium PostgreSQL CDC connector idempotently
make register-cdc

# 4. Inject a deterministic chaos batch (valid, late, fraud burst, dupes, poison pills)
make seed-chaos

# 5. Resolve Iceberg REST snapshots into DuckDB, build Gold models & run 87 dbt tests
make analytics

# 6. Run the zero-variance Decimal(18,4) reconciliation gate
make reconcile

# 7. Run the live SIGKILL crash/recovery chaos test suite
#    (requires pytest, psycopg2-binary, kafka-python-ng, requests, duckdb, Faker)
make test-chaos

# 8. Check live container resource usage or tear down cleanly
make stats
make down-clean
```

<details>
<summary><b>All <code>make</code> targets (<code>make help</code>)</b></summary>

| Target | Description |
|---|---|
| `make help` | List all available targets |
| `make validate-compose` | Validate Compose config, `< 9 GB` RAM budget, healthchecks, and KRaft mode |
| `make build` | Build custom `spark-streaming`, `chaos-producer`, and `analytics` images |
| `make up` | Start all services and wait for healthy status |
| `make down` | Stop containers while preserving volumes & Spark checkpoints |
| `make down-clean` | Stop containers and remove all named volumes |
| `make register-cdc` | Idempotently register Debezium connector and verify `RUNNING` |
| `make seed-chaos` | Run deterministic batch (`seed=42`: 51 PG txns, 10 dupes, 5 poison pills, 1 fraud burst) |
| `make stream-logs` | Tail PySpark Structured Streaming logs |
| `make analytics` | Run `resolve_iceberg_views.py` -> `dbt run` -> `dbt test` |
| `make reconcile` | Execute `analytics/reconcile.py` (`0.0000` variance gate) |
| `make test-unit` | Run 88 fast offline unit tests (auto-uses container or host pytest) |
| `make test-e2e` | Run live E2E CDC -> Iceberg -> Gold -> Reconciliation tests |
| `make test-chaos` | Run live mid-stream `SIGKILL` crash/recovery pytest suite |
| `make stats` | Print live `docker stats` memory & CPU usage |

</details>

---

## Tech Stack (Pinned Versions)

| Layer | Technology | Pinned Version |
|---|---|---|
| **OLTP Source** | PostgreSQL (`wal_level=logical`, `pgoutput`, `REPLICA IDENTITY FULL`) | `16.6-alpine` |
| **CDC Engine** | Debezium Connect (`decimal.handling.mode=string`) | `2.7.3.Final` |
| **Event Bus** | Apache Kafka (KRaft mode — no Zookeeper) | `3.8.1` |
| **Object Storage** | Silo / MinIO S3-compatible (`pgsty/silo`, `pgsty/mc`) | `RELEASE.2026-12-16T00-00-00Z` |
| **Lakehouse Catalog** | Tabular Iceberg REST Catalog (Postgres JDBC backend) | `1.6.0` |
| **Stream Processing** | PySpark Structured Streaming + Iceberg Runtime / AWS Bundle | `3.5.3` / `1.6.1` |
| **Analytics & Modeling** | DuckDB (`httpfs`, `avro`, `iceberg`) + dbt Core / `dbt-duckdb` | `1.2.2` / `1.9.4` / `1.9.3` |
| **Testing & CI** | `pytest` + GitHub Actions | `8.3.5` |

---

## Repository Layout

```text
fintech-cdc-lakehouse/
├── docker-compose.yml               # 9-service memory-capped stack (< 9 GB), KRaft, healthchecks
├── Makefile                         # Developer & verification targets
├── LICENSE                          # MIT License
├── docker/
│   ├── spark/Dockerfile             # Spark 3.5.3 + 6 baked Kafka/Iceberg/AWS JARs
│   ├── python-app/Dockerfile        # Python 3.12 chaos producer image
│   └── analytics/Dockerfile         # Python 3.12 + DuckDB (pre-baked httpfs/avro/iceberg) + dbt
├── infra/
│   ├── postgres/init.sql            # iceberg_catalog DB + NUMERIC(18,4) OLTP schema + REPLICA IDENTITY FULL
│   └── debezium/                    # Connector config + idempotent register-connector.sh
├── producer/                        # Exact Decimal chaos producer (valid, late, fraud, dupes, poison pills)
├── streaming/                       # PySpark 3.5.3 CDC job, Iceberg v2 DDL, pure validation & fraud rules
├── analytics/
│   ├── resolve_iceberg_views.py     # Atomic Iceberg REST metadata-location -> DuckDB view bridge
│   ├── reconcile.py                 # Zero-variance Decimal(18,4) reconciliation gate
│   └── dbt_fintech/                 # 5 staging views + 6 Gold Star Schema marts + 87 dbt tests
├── tests/
│   ├── test_unit_transformations.py # 88 offline unit tests
│   ├── test_cdc_pipeline_e2e.py     # 3 live E2E pipeline tests
│   └── test_chaos_and_recovery.py   # Live SIGKILL crash/recovery & cross-restart dedup test
├── docs/
│   ├── architecture.md              # System spec, versions matrix, RAM budget, schemas & reconciliation spec
│   └── design-notes.md              # Internals, trade-offs, CI integration post-mortems & 100x scaling notes
└── .github/workflows/
    ├── ci.yml                       # Fast validation, 88 unit tests & Docker infra smoke
    └── e2e-chaos.yml                # Full live Docker E2E, dbt Gold, reconciliation & SIGKILL chaos suite
```

---

## Documentation

- **[`docs/architecture.md`](docs/architecture.md)** — System architecture, pinned versions matrix, RAM budget table, exact schemas for OLTP/Bronze/Silver/Gold layers, Iceberg <-> DuckDB snapshot bridge design, and reconciliation invariants.
- **[`docs/design-notes.md`](docs/design-notes.md)** — PostgreSQL logical replication internals, Iceberg v2 vs. raw Parquet trade-offs, Spark stateful streaming & DLQ design, 6 integration bugs resolved in CI, memory/chaos measurements, and 100× scale bottlenecks.

---

## License

Released under the [MIT License](LICENSE).