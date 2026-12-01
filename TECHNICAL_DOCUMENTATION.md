# DATANEXUS Technical Documentation

## 1. Environment & Runtime Compatibility

- **Python**: `3.12.15` (virtual environment at `.venv/`).
- **Java Runtime for PySpark 4.0.5**: OpenJDK `17.0.21.1` (`/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home`). Java 24+ removes `SecurityManager` / `Subject.getSubject`, which Hadoop 3.4 inside PySpark 4.0 invokes; DATANEXUS explicitly binds `JAVA_HOME` to OpenJDK 17 in `SparkSession` setup and launcher scripts.
- **Database**: PostgreSQL 17 (`postgresql@17` isolated local cluster on port `55432` via `scripts/init_local_pg.sh`, or Docker Compose `postgres` service). SQLite is supported via `DATANEXUS_DATABASE_URL` for isolated unit test runs.

## 2. Database Schema & Migrations

Migrations run idempotently at FastAPI startup via `datanexus.db.migrations.run_migrations()` and are tracked in `dn_schema_migrations`.

Core metadata tables:
- `dn_pipeline_definitions`
- `dn_pipeline_runs`
- `dn_task_executions`
- `dn_ingestion_batches`
- `dn_checkpoint_states`
- `dn_data_quality_reports`
- `dn_rejected_records`
- `dn_lakehouse_assets`
- `dn_lineage_edges`
- `dn_recovery_logs`
- `dn_stream_event_metrics`
- `dn_benchmark_results`
- `dn_audit_logs`

## 3. Idempotency, Watermarks, DLQ Replay & Deduplication Mechanics

1. **UTC Watermark Filtering & Batch Sync**: `apply_watermark_filter()` in `datanexus/sources/base.py` normalizes ISO-8601 timestamps to UTC (`pd.to_datetime(..., utc=True)`) to avoid lexicographical `Z` vs `+00:00` ordering bugs. Full `batch` overwrites synchronize dataset ingestion checkpoints in `dn_checkpoint_states` so subsequent `incremental` runs consume newer deltas cleanly.
2. **Ingestion Deduplication**: Incoming DataFrames compute `_dn_record_hash = sha256(key_columns)` and drop duplicates both within the incoming batch and against existing Bronze Parquet hashes during incremental runs.
3. **Silver PySpark Deduplication**: Uses `Window.partitionBy("order_id").orderBy(F.col("order_ts").desc_nulls_last())` with `row_number() == 1`, `spark.sql.session.timeZone=UTC`, and PyArrow-backed Parquet reads for PostgreSQL sync. Full Silver/Gold overwrites clear the target dataset directory prior to Parquet write so stale partitions from prior runs do not accumulate.
4. **Safe DLQ Replay**: `DataQualityEngine.replay_dlq()` re-evaluates unprocessed `dn_rejected_records` using deterministic whitespace/casing normalization only (never altering invalid quantities or missing foreign keys), deduplicates valid records against Bronze, marks only validated/deduplicated rows `reprocessed=True`, and keeps genuinely invalid records quarantined.
5. **Checkpoint Recovery & Failure Classification**: `RecoveryEngine.recover_failed_run(run_id)` inspects `dn_task_executions`, skips tasks with `status in {"success", "skipped_checkpoint"}`, and resumes from the failed node. `RecoveryEngine` classifies failed runs as `injected_fault`, `historical_superseded`, or `unresolved_operational`.
6. **Idempotent Service Launcher**: `scripts/start_datanexus.sh` verifies live HTTP health and `lsof` port listeners before launching `uvicorn` or `streamlit`, preventing duplicate processes and stale PID files.

## 4. Built-in Pipelines

- `ecommerce_lakehouse_etl`: `ingest_customers`, `ingest_products`, `ingest_orders` -> `validate_orders_bronze` -> `spark_silver_orders` -> `spark_gold_marts`.
- `incremental_orders_sync`: `incremental_orders_ingest` -> `validate_orders_incremental` -> `spark_silver_refresh` -> `spark_gold_refresh`.
- `streaming_microbatch_etl`: `produce_telemetry_events` -> `consume_telemetry_microbatch`.
- `lakehouse_quality_audit`: `audit_quality_and_sql`.
