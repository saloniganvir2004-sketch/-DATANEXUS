# DATANEXUS Experimental Validation Guide

## 1. Reproducibility Instructions

To regenerate all sample datasets and execute the complete benchmark suite cleanly on macOS Apple Silicon or Linux:

```bash
cd DATANEXUS
source .venv/bin/activate
bash scripts/init_local_pg.sh
python scripts/generate_sample_data.py
python -m benchmarks.runner
```

All measurements are persisted to PostgreSQL (`dn_benchmark_results`) and exported to `benchmarks/results/latest_benchmarks.json`.

## 2. Experiment Matrix

1. **Batch Scaling (`batch_scaling`)**:
   - **Configurations**: Small (`5,000` rows), Medium (`50,000` rows), Large (`200,000` rows) synthetic Parquet orders grouped by `(region, category)`.
   - **Engines Compared**: Pandas `2.3.3`, DuckDB SQL `1.5.6`, PySpark `4.0.5` (`local[4]`).
2. **Partitioned vs. Unpartitioned Scan (`partition_pruning`)**:
   - **Configuration**: `100,000` rows stored both as a single Parquet file and as a 14-day Hive-partitioned Parquet directory (`order_date=YYYY-MM-DD`).
   - **Predicate**: Selective filter `WHERE order_date = '2026-11-07'`.
3. **Incremental vs. Full-Load Ingestion (`incremental_vs_full`)**:
   - **Configuration**: Parquet serialization of `10,000`-row full snapshot vs. `1,000`-row incremental watermark delta.
4. **Data Quality Validation Performance (`data_quality`)**:
   - **Configuration**: `DataQualityEngine.validate()` evaluating 4 rules (`not_null`, `unique`, `numeric_range`, `allowed_values`) at `5,000` and `50,000` rows.
5. **Streaming Micro-Batch Throughput (`streaming`)**:
   - **Configuration**: `StreamProducer` publishing `2,000` telemetry events with 5% injected corruption, followed by `StreamConsumer` validation, event-time windowing, and DLQ routing.
6. **Fault Injection & Checkpoint Recovery (`fault_recovery`)**:
   - **Configuration**: `ecommerce_lakehouse_etl` executed end-to-end (`6` DAG tasks), re-run with `inject_failure_task="spark_gold_marts"`, then recovered via `RecoveryEngine.recover_failed_run()`.

## 3. Limitations

- PySpark runs in `local[4]` single-node JVM mode; multi-node network shuffle overhead is not captured in local benchmarks.
- `LocalEventBroker` persists events to local JSONL files rather than a networked multi-broker Kafka cluster.
- DuckDB and Pandas operate entirely in local memory on datasets sized up to 200,000 rows, which favors vectorized single-node engines over JVM Spark startup latency on small datasets.
