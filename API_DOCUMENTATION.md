# DATANEXUS API Documentation

Base URL (local default): `http://127.0.0.1:8000`
Interactive OpenAPI Docs: `http://127.0.0.1:8000/docs`

All domain errors return structured JSON:

```json
{
  "error": {
    "code": "VALIDATION_ERROR",
    "message": "Human-readable description",
    "details": {}
  }
}
```

## Endpoints

### Health & Observability
- `GET /` — Platform metadata (`platform`, `version`, `edition`, `docs_url`).
- `GET /health` and `GET /api/v1/health` — Database health, Spark configuration, streaming mode, MinIO status, CPU/memory telemetry, platform health score (`unresolved_failed_runs`, `historical_failed_runs`, `unprocessed_dlq_records`), and v1/v2/v3 capability map.
- `GET /api/v1/observability/overview` — Exact DB-aggregated KPIs (`total_pipeline_runs`, `success_rate_pct`, `latest_pipeline_health_pct`, `records_processed`, `unprocessed_dlq_records`, `avg_quality_score`, `avg_throughput_rps`), recent runs, and audit logs.

### Pipelines & Orchestration
- `GET /api/v1/pipelines` — List registered DAG pipeline definitions.
- `POST /api/v1/pipelines/{pipeline_name}/run` — Trigger pipeline execution. Body: `{"trigger_type": "manual", "inject_failure_task": null, "params": {}}`.
- `POST /api/v1/pipelines/{pipeline_name}/backfill` — Execute partition backfill. Body: `{"partitions": ["2026-11-23", "2026-11-24"]}`.
- `GET /api/v1/pipelines/runs?limit=40` — List recent pipeline executions.
- `GET /api/v1/pipelines/runs/{run_id}` — Detailed run telemetry and per-task execution breakdown.

### Ingestion
- `GET /api/v1/ingestion/samples` — List available files in `data/raw_samples/` and `data/uploads/`.
- `POST /api/v1/ingestion/upload` — Multipart form upload (`file`, `dataset_name`, `mode`, `watermark_column`) with extension allowlist, size limit, and path-traversal protection.
- `POST /api/v1/ingestion/run` — Run connector ingestion (`csv`, `json`, `postgres`, `rest_api`).
- `GET /api/v1/ingestion/batches?limit=40` — List ingestion batches, inferred schemas, duplicate counts, and watermarks.

### Lakehouse Explorer
- `GET /api/v1/lakehouse/assets?layer=` — List registered Bronze, Silver, and Gold assets.
- `GET /api/v1/lakehouse/assets/{layer}/{dataset_name}/preview?limit=50` — Preview rows, column dtypes, and Hive partitions.

### Processing Laboratory
- `POST /api/v1/processing/spark-etl` — Execute PySpark Bronze -> Silver -> Gold jobs directly.
- `POST /api/v1/processing/sql-comparison?dataset_name=orders_clean&layer=silver` — Run DuckDB SQL aggregation over Parquet.
- `POST /api/v1/processing/partition-pruning` — Compare partitioned vs unpartitioned Parquet scan latency.

### Streaming Intelligence
- `GET /api/v1/streaming/status` — Topic offsets, consumer lag, DLQ count, and throughput history.
- `POST /api/v1/streaming/produce` — Produce batch of telemetry events (`count`, `inject_corrupt_ratio`).
- `POST /api/v1/streaming/consume` — Consume pending micro-batch, update checkpoint offset, write Bronze/Silver + DLQ.

### Data Quality Center
- `GET /api/v1/quality/reports?limit=40` — List quality reports and rule-level results.
- `GET /api/v1/quality/rejected?limit=100` — List quarantined DLQ records (`reprocessed` status included).
- `POST /api/v1/quality/audit` — Trigger `lakehouse_quality_audit` pipeline.
- `GET /api/v1/quality/dlq/summary` — Breakdown of unprocessed and reprocessed DLQ counts grouped by dataset and rule.
- `POST /api/v1/quality/dlq/replay?dataset_name=orders&limit=5000` — Safely re-validate quarantined DLQ records with deterministic whitespace/casing normalization, deduplicate against Bronze, promote only valid records, and retain invalid records in quarantine.

### Lineage & Recovery
- `GET /api/v1/lineage/graph` — Return lineage nodes and transformation edges.
- `GET /api/v1/lineage/impact/{asset_id}` — Return upstream ancestors and downstream dependents.
- `GET /api/v1/recovery/overview` — Failed runs, active checkpoints, recovery logs, and health assessment.
- `POST /api/v1/recovery/recover/{run_id}` — Trigger deterministic checkpoint recovery for a failed run.

### Benchmarks
- `GET /api/v1/benchmarks/results?limit=100` — Retrieve benchmark measurements and hardware metadata.
- `POST /api/v1/benchmarks/run` — Execute benchmark suite (`{"include_large": false}`).
