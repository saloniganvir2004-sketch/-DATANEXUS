# DATANEXUS

**Autonomous Data Engineering, Pipeline Orchestration & Distributed Data Processing Platform**

---

## 1. Project Introduction

**DATANEXUS** is a modular, open-source Data Engineering platform designed to demonstrate end-to-end data lifecycle engineering: multi-source ingestion, automated schema inference and drift detection, data quality scoring with dead-letter quarantine, distributed PySpark and DuckDB SQL transformations across a Bronze/Silver/Gold lakehouse, local event streaming, dataset lineage tracking, and deterministic checkpoint-based failure recovery.

---

## 2. Problem Statement

Modern analytical platforms ingest heterogeneous batch and streaming datasets that frequently experience schema drift, duplicate records, malformed payloads, and partial pipeline failures. Ad-hoc ETL scripts lack idempotency, observability, data quality guarantees, and resumable recovery. DATANEXUS addresses these engineering challenges with a unified metadata-driven lakehouse architecture backed by PostgreSQL, Apache Parquet, PySpark, DuckDB, FastAPI, and Streamlit.

---

## 3. Engineering Objectives

1. **Idempotent Multi-Source Ingestion**: Support CSV, JSON/NDJSON, PostgreSQL, REST APIs, and event streams with SHA-256 deduplication and watermark checkpoints.
2. **Lakehouse Storage Architecture**: Organize data into **Bronze** (raw), **Silver** (cleaned, deduplicated, Hive-partitioned Parquet), and **Gold** (analytics-ready dimensional marts) persisted to Parquet and PostgreSQL.
3. **Automated Data Quality & DLQ Quarantine**: Validate nullability, uniqueness, data types, numeric ranges, enum sets, and referential integrity while quarantining invalid rows.
4. **Deterministic Failure Recovery**: Persist task-level and watermark checkpoints in PostgreSQL so failed DAGs resume from the point of failure without reprocessing completed upstream tasks.
5. **Reproducible Performance Benchmarking**: Measure Pandas, DuckDB SQL, PySpark, partition pruning, streaming throughput, and recovery speedups on real local hardware.

---

## 4. Architecture Diagram

```mermaid
flowchart LR
    subgraph Sources["Data Source Layer"]
        CSV["CSV Datasets"]
        JSON["JSON / NDJSON"]
        PGSRC["PostgreSQL Source"]
        REST["REST API Endpoints"]
        STRM["Telemetry Event Stream"]
    end

    subgraph Ingestion["Ingestion & Validation"]
        ING["Ingestion Engine\n(Schema Drift + SHA-256 Dedup)"]
        DQ["Data Quality Engine\n(Rules + GE Compat + DLQ)"]
    end

    subgraph Lakehouse["Lakehouse & Warehouse Storage"]
        BRZ["Bronze Layer\n(Raw Parquet + PG)"]
        SLV["Silver Layer\n(Partitioned Parquet + PG)"]
        GLD["Gold Layer\n(Analytical Marts + PG)"]
        DLQ["Dead-Letter Queue\n(JSON Quarantine + PG)"]
    end

    subgraph Compute["Processing & Orchestration"]
        SPK["PySpark 4.0.5\n(Window Dedup, Joins, Window Rank)"]
        DUCK["DuckDB SQL Engine\n(Partition Pruning)"]
        DAG["Topological DAG Orchestrator\n& Checkpoint Recovery"]
    end

    subgraph ControlPlane["API & Observability"]
        API["FastAPI Backend (:8000)"]
        PGMETA["PostgreSQL 17 Metadata\n(Runs, Checkpoints, Lineage, Audits)"]
        UI["10-Page Streamlit Console (:8501)"]
    end

    CSV --> ING
    JSON --> ING
    PGSRC --> ING
    REST --> ING
    STRM --> ING
    ING --> BRZ
    BRZ --> DQ
    DQ -->|Rejected| DLQ
    DQ -->|Valid| SPK
    SPK --> SLV
    SLV --> SPK
    SPK --> GLD
    SLV --> DUCK
    DAG --> ING
    DAG --> SPK
    DAG --> PGMETA
    API --> DAG
    API --> PGMETA
    UI --> API
```

---

## 5. Technology Stack

| Layer | Implemented in v1.0 | Roadmap / Container Profile (v2.0+) |
| :--- | :--- | :--- |
| **Language & Runtime** | Python 3.12.15, OpenJDK 17 (ARM64) | — |
| **Distributed Processing** | Apache Spark / PySpark 4.0.5 (`local[4]`) | Multi-node Spark cluster |
| **Analytical SQL** | DuckDB 1.5.6, SQLAlchemy 2.1.9 | — |
| **Relational Metadata & Warehouse** | PostgreSQL 17 (`psycopg` 3.3.9) | — |
| **Lakehouse Storage** | Apache Parquet (`pyarrow` 20.0.0), JSON, CSV | MinIO S3 (`v2-storage` Docker profile) |
| **Streaming** | Durable local offset-tracked event broker & consumer | Apache Kafka (`v2-streaming` Docker profile) |
| **Orchestration** | Topological Python DAG runner + Airflow DAG templates | Apache Airflow scheduler |
| **Data Quality & Modeling** | Native DQ Engine + GE JSON suite compatibility + dbt SQL models | Automated dbt Core & GE checkpoints |
| **API & Dashboard** | FastAPI 0.165.0, Uvicorn 0.55.0, Streamlit 1.67.0, Plotly 5.24.1 | — |
| **Testing & Observability** | Pytest 8.4.2, `structlog`, `psutil` | ML anomaly detection (v3.0) |

---

## 6. Core Features

- **Multi-source ingestion** (`CSVSourceConnector`, `JSONSourceConnector`, `PostgresSourceConnector`, `RestAPISourceConnector`, `StreamSourceConnector`).
- **Incremental ETL** with watermark persistence (`CheckpointState`), SHA-256 deduplication, and additive/breaking schema evolution checks.
- **PySpark Silver & Gold transformations** with window-function deduplication, multi-table joins, dense ranking, and Hive-partitioned Parquet output.
- **DuckDB partition pruning laboratory** demonstrating selective directory skipping on partitioned Parquet datasets.
- **Data quality scoring & DLQ quarantine** isolating malformed records with rule-level diagnostics.
- **Deterministic checkpoint recovery** skipping completed upstream DAG tasks after fault injection or runtime failures.
- **Dataset lineage graph & impact tracing** persisted in PostgreSQL (`LineageEdge`).

---

## 7. Module Descriptions

- `datanexus/core/` — Pydantic settings (`config.py`), centralized domain exceptions (`exceptions.py`), structured JSON logging (`logging.py`), and path/SQL/SSRF security guards (`security.py`).
- `datanexus/db/` — SQLAlchemy 2.0 engine (`engine.py`), 13 metadata/observability ORM models (`models.py`), and idempotent schema migrations (`migrations.py`).
- `datanexus/sources/` — Heterogeneous source connectors (`csv_source.py`, `json_source.py`, `postgres_source.py`, `rest_source.py`, `stream_source.py`).
- `datanexus/ingestion/` — Schema inference and drift classification (`schema_detector.py`) and batch/incremental ingestion engine (`engine.py`).
- `datanexus/quality/` — Declarative quality rules (`rules.py`), Great Expectations JSON suite translator (`expectations_compat.py`), and validation/DLQ engine (`engine.py`).
- `datanexus/storage/` — Bronze/Silver/Gold Parquet + PostgreSQL storage manager (`lakehouse.py`) and optional MinIO status adapter (`minio_adapter.py`).
- `datanexus/processing/` — Managed OpenJDK 17 `SparkSession` factory (`spark_session.py`), PySpark ETL (`spark_etl.py`), and DuckDB SQL / partition pruning engine (`sql_engine.py`).
- `datanexus/streaming/` — Append-only durable local event broker (`broker.py`), telemetry producer (`producer.py`), and event-time windowed consumer with DLQ (`consumer.py`).
- `datanexus/orchestration/` — Topological DAG runner (`dag.py`) and 4 built-in pipelines (`pipelines.py`).
- `datanexus/recovery/` & `datanexus/lineage/` — Checkpoint recovery (`RecoveryEngine`) and dataset lineage graph (`LineageTracker`).
- `datanexus/api/` — Modular FastAPI application (`app.py`) and 10 domain route modules.
- `dashboard/` — Custom dark-mode 10-page Streamlit enterprise console.
- `benchmarks/` — Reproducible benchmark runner (`runner.py`) persisting results to PostgreSQL and JSON.

---

## 8. Installation Instructions

```bash
git clone https://github.com/saloniganvir2004-sketch/-DATANEXUS.git DATANEXUS
cd DATANEXUS
python3.12 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
pip install --no-deps -e .
cp .env.example .env
```

Ensure OpenJDK 17 (`openjdk@17`) and PostgreSQL 17 (`postgresql@17`) are installed (on macOS Apple Silicon via Homebrew):

```bash
brew install openjdk@17 postgresql@17
```

---

## 9. Execution Instructions

### One-Command Local Launch (PostgreSQL 17 + FastAPI + Streamlit)

```bash
bash scripts/start_datanexus.sh
```

- **FastAPI Interactive Docs**: `http://127.0.0.1:8000/docs`
- **Streamlit Enterprise Dashboard**: `http://127.0.0.1:8501`

### Stop Local Services

```bash
bash scripts/stop_datanexus.sh
```

### Run End-to-End Demo & Benchmarks via CLI

```bash
.venv/bin/python scripts/generate_sample_data.py
.venv/bin/python scripts/run_e2e_demo.py
.venv/bin/python -m benchmarks.runner
```

### Docker Compose (Core & Optional v2.0 Profiles)

```bash
# Core stack (PostgreSQL + FastAPI + Streamlit)
docker compose up -d

# Include optional v2.0 MinIO or Kafka profiles
docker compose --profile v2-storage --profile v2-streaming up -d
```

---

## Dashboard Preview

![DATANEXUS Enterprise Dashboard](docs/screenshots/dashboard-overview.png)

## 10. Dashboard Modules

The Streamlit UI (`dashboard/app.py` + `dashboard/pages/`) provides 10 operational views connected directly to the FastAPI backend:

1. **01. Command Center** — Platform health, execution status distribution, throughput KPIs, and audit logs.
2. **02. Pipeline Control** — DAG execution, partition backfills, fault injection, and task-level logs.
3. **03. Data Ingestion** — Dataset upload (CSV/JSON), connector triggers, watermark tracking, and schema viewer.
4. **04. Processing Laboratory** — PySpark Silver/Gold runs, DuckDB SQL comparisons, and partition pruning experiments.
5. **05. Streaming Intelligence** — Telemetry event producer, micro-batch consumer, offset lag, and DLQ tracking.
6. **06. Data Quality Center** — Quality score trends, rule pass rates, and quarantined record inspector.
7. **07. Lakehouse Explorer** — Bronze, Silver, and Gold asset catalog, schemas, partitions, and row previews.
8. **08. Lineage Explorer** — Interactive Sankey lineage flow and upstream/downstream impact tracing.
9. **09. Recovery Center** — Failed run triage, checkpoint state viewer, and one-click recovery replay.
10. **10. Performance Observatory** — Measured multi-engine latency/throughput charts and benchmark records.

---

## 11. API Documentation

See [API_DOCUMENTATION.md](file:///Users/saloniganvir/.gemini/antigravity/scratch/DATANEXUS/API_DOCUMENTATION.md) for full request/response schemas and endpoint references, or open `/docs` while FastAPI is running.

---

## 12. Experimental Results

Measured on **macOS arm64 (10 CPU cores, 16 GB RAM), Python 3.12.15, Apache Spark 4.0.5**:

- **200,000-row Batch Aggregation**: DuckDB SQL `7.12 ms` (`28.09M rows/s`), Pandas `32.57 ms` (`6.14M rows/s`), PySpark `127.50 ms` (`1.57M rows/s`).
- **Hive Partition Pruning (100,000 rows)**: `0.93 ms` partitioned vs `1.19 ms` unpartitioned (`1.28x` speedup).
- **Incremental vs Full Load**: `1.06 ms` (1k delta) vs `3.63 ms` (10k full load) — `70.8%` latency reduction.
- **Fault Injection & Checkpoint Recovery**: `590.94 ms` recovery vs `3,233.48 ms` full pipeline — `81.72%` time saved by skipping 5 completed upstream tasks.

Full details are documented in [EXPERIMENTS.md](file:///Users/saloniganvir/.gemini/antigravity/scratch/DATANEXUS/EXPERIMENTS.md) and [BENCHMARK_RESULTS.md](file:///Users/saloniganvir/.gemini/antigravity/scratch/DATANEXUS/BENCHMARK_RESULTS.md).

---

## 13. Testing Results

Automated suite executed via `pytest tests/ -v`:

- **18 / 18 tests passed** (`14.87s`), covering security validation, schema evolution, UTC watermark synchronization and incremental deduplication, Data Quality + GE compatibility + safe DLQ replay, PySpark Silver/Gold + partition pruning, local streaming + DLQ, DAG cycle detection + checkpoint recovery, and FastAPI end-to-end integration.
- All 10 Streamlit dashboard pages plus `dashboard/app.py` rendered cleanly against the live FastAPI backend via `streamlit.testing.v1.AppTest`.

---

## 14. Current Implementation Status

- **Version 1.0 (Complete & Verified)**: Multi-source ingestion, batch & incremental ETL, PySpark Silver/Gold processing, DuckDB SQL & partition pruning, PostgreSQL 17 + Parquet lakehouse, DQ scoring & DLQ, local durable streaming, deterministic checkpoint recovery, lineage tracking, FastAPI backend, 10-page Streamlit UI, test suite, and benchmarks.
- **Version 2.0 (Architectural Foundations Included)**: Apache Airflow DAG templates (`orchestration/airflow/dags/`), dbt Core SQL models (`transformations/dbt_datanexus/`), and Docker Compose profiles for MinIO and Kafka (`docker-compose.yml`).
- **Version 3.0 (Planned Roadmap)**: ML-based anomaly detection, automated pipeline optimization, and predictive pipeline health.

---

## 15. Future Development Roadmap

- **Version 2.0**: Activate distributed Kafka streaming, containerized Airflow scheduling, automated dbt Core execution, and MinIO S3 object storage.
- **Version 3.0**: Statistical/ML anomaly detection on data quality trends, predictive SLA risk scoring, and adaptive Spark partition tuning.
