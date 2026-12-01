# DATANEXUS System Architecture

## 1. Architectural Overview

DATANEXUS follows a modular, layered Data Engineering architecture separating control plane, compute engines, metadata persistence, and lakehouse storage. Every execution step emits structured logs (`structlog`) and persists operational telemetry into PostgreSQL 17.

## 2. Layer Responsibilities

1. **Data Source Layer (`datanexus/sources/`)**:
   - `CSVSourceConnector`, `JSONSourceConnector`, `PostgresSourceConnector`, `RestAPISourceConnector`, `StreamSourceConnector`.
   - Implements a unified `DataSourceConnector.read()` contract supporting watermark-filtered incremental reads.

2. **Data Ingestion Engine (`datanexus/ingestion/`)**:
   - Infers column logical types and nullability (`infer_schema`).
   - Compares incoming schemas against the latest `IngestionBatch` to classify `initial`, `compatible`, `additive_evolution`, or `breaking_change`.
   - Computes SHA-256 row digests (`_dn_record_hash`) for intra-batch and cross-batch deduplication.
   - Advances `CheckpointState` watermarks atomically upon successful Bronze persistence.

3. **Lakehouse Storage Layer (`datanexus/storage/`)**:
   - **Bronze**: Raw ingested datasets stored in Snappy-compressed Parquet and PostgreSQL (`bronze_*`).
   - **Silver**: Cleaned, type-cast, deduplicated datasets stored as Hive-partitioned Parquet (`order_date=...`) and PostgreSQL (`silver_*`).
   - **Gold**: Aggregated dimensional/analytical marts (`customer_revenue_mart`, `category_performance_mart`) stored in Parquet and PostgreSQL (`gold_*`).
   - **DLQ**: Quarantined records written to JSON files (`data/lakehouse/dlq/<dataset>/`) and indexed in `dn_rejected_records`.

4. **Processing Engines (`datanexus/processing/`)**:
   - **PySpark 4.0.5 (`SparkETLProcessor`)**: Executes distributed cleaning, window-based deduplication (`row_number() over (partition by order_id)`), multi-table joins, aggregations, and regional dense ranking (`dense_rank()`). Runs on OpenJDK 17 (`local[4]`, AQE enabled, UTC session timezone).
   - **DuckDB SQL (`SQLProcessingEngine`)**: Executes fast in-process analytical SQL directly over Hive-partitioned Parquet files and measures partition pruning speedups.

5. **Streaming Engine (`datanexus/streaming/`)**:
   - **Version 1.0 Active Mode (`local`)**: `LocalEventBroker` writes monotonically offset-indexed JSONL event logs; `StreamConsumer` tracks consumer group offsets in `dn_checkpoint_states`, validates events, aggregates 1-minute event-time windows, and routes invalid events to a DLQ topic.
   - **Version 2.0 Profile (`kafka`)**: Docker Compose `v2-streaming` profile provisions Apache Kafka 3.9.0.

6. **Orchestration, Lineage & Recovery (`datanexus/orchestration/`, `datanexus/lineage/`, `datanexus/recovery/`)**:
   - `DAGRunner` validates DAGs via topological sort (rejecting cycles), executes tasks with configurable retry backoff, records `TaskExecution` checkpoints, and supports fault injection.
   - `RecoveryEngine` diagnoses failed runs, skips completed upstream tasks via checkpoint state, re-executes from the failed task, and records `RecoveryLog`.
   - `LineageTracker` builds an end-to-end graph from `dn_lineage_edges` and computes upstream/downstream impact via BFS.

7. **Future Extensions (Planned / Not Active in v1.0 Core)**:
   - Delta Lake / Apache Iceberg ACID table formats.
   - Kubernetes Helm deployment manifests.
   - Cloud object storage (S3/GCS) beyond local MinIO Docker profile.
   - ML-based anomaly detection and predictive SLA optimization (v3.0).
