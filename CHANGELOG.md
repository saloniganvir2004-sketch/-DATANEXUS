# Changelog

## [1.0.0] - 2026-12-01

### Added
- **Core Platform**: Pydantic configuration, centralized exceptions, `structlog` JSON logging, and input/path/SSRF security utilities.
- **Database & Metadata**: SQLAlchemy 2.0 ORM models (`dn_*`), idempotent schema migrations, and PostgreSQL 17 local cluster script.
- **Multi-Source Ingestion**: CSV, JSON/NDJSON, PostgreSQL, REST API, and stream source connectors with schema evolution detection, SHA-256 deduplication, and watermark checkpoints.
- **Lakehouse & Processing**: Bronze/Silver/Gold Parquet + PostgreSQL storage, PySpark 4.0.5 Silver/Gold transformations, and DuckDB partition pruning experiments.
- **Data Quality & Recovery**: Rule-based quality engine with Great Expectations JSON suite compatibility, DLQ quarantine, topological DAG orchestrator, and deterministic checkpoint recovery.
- **Streaming & Lineage**: Durable local offset-tracked stream broker, event-time windowed consumer, and source-to-gold lineage graph.
- **API & Dashboard**: FastAPI REST service (`/api/v1/*`) and 10-page dark-theme Streamlit enterprise console.
- **Version 2.0 Foundations**: Airflow DAG definitions (`orchestration/airflow/dags/`), dbt Core SQL project (`transformations/dbt_datanexus/`), and modular Docker Compose profiles (`v2-storage`, `v2-streaming`).
