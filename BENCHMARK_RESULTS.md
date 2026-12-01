# DATANEXUS Benchmark Results

**Run Timestamp (UTC):** `2026-12-01T05:41:08.472685+00:00`  
**Hardware / Environment:** `macOS-26.7.3-arm64-arm-64bit` (`arm64`), 10 CPU cores, 16.0 GB RAM, Python `3.12.15`, Apache Spark `4.0.5` (`local[4]`), DuckDB `1.5.6`, Pandas `2.3.3`.

---

## 1. Batch Processing Scaling (Pandas vs. DuckDB SQL vs. PySpark)

| Experiment | Dataset Rows | Engine | Duration (ms) | Throughput (rows/s) | Process RSS (MB) |
| :--- | ---: | :--- | ---: | ---: | ---: |
| `batch_agg_small` | 5,000 | `pandas` | 22.17 | 225,530.00 | 181.66 |
| `batch_agg_small` | 5,000 | `duckdb_sql` | 4.95 | 1,010,101.01 | 192.02 |
| `batch_agg_small` | 5,000 | `pyspark` | 1,555.23 | 3,214.96 | 192.78 |
| `batch_agg_medium` | 50,000 | `pandas` | 9.32 | 5,364,806.87 | 262.81 |
| `batch_agg_medium` | 50,000 | `duckdb_sql` | 5.02 | 9,960,159.36 | 262.97 |
| `batch_agg_medium` | 50,000 | `pyspark` | 135.45 | 369,139.90 | 262.97 |
| `batch_agg_large` | 200,000 | `pandas` | 32.57 | 6,140,620.20 | 480.92 |
| `batch_agg_large` | 200,000 | `duckdb_sql` | 7.12 | 28,089,887.64 | 481.88 |
| `batch_agg_large` | 200,000 | `pyspark` | 127.50 | 1,568,627.45 | 481.88 |

**Engineering Observations:**
- On `batch_agg_small`, PySpark incurs initial JVM/Catalyst compilation warmup (`1,555.23 ms`). Once warm at `200,000` rows, PySpark processes `1,568,627.45 rows/s` (`127.50 ms`).
- DuckDB's vectorized C++ Parquet engine achieves the lowest latency across all three single-node scales (`4.95 ms` to `7.12 ms`).

---

## 2. Partition Pruning (100,000 Rows, Selective `order_date` Filter)

| Experiment | Partitioned | Duration (ms) | Throughput (rows/s) | Speedup |
| :--- | :--- | ---: | ---: | ---: |
| `partition_pruning_unpartitioned` | No | 1.19 | 84,033,613.45 | 1.00x |
| `partition_pruning_hive` | Yes (`order_date`) | 0.93 | 100,000,000.00 | **1.28x** |

---

## 3. Incremental vs. Full-Load Ingestion

| Experiment | Mode | Rows | Duration (ms) | Throughput (rows/s) | Latency Reduction |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `ingestion_full_load_10k` | `full_load` | 10,000 | 3.63 | 2,754,820.94 | — |
| `ingestion_incremental_1k_delta` | `incremental` | 1,000 | 1.06 | 943,396.23 | **70.80%** |

---

## 4. Data Quality Validation Overhead (4 Rules)

| Experiment | Rows | Duration (ms) | Throughput (rows/s) | Quality Score |
| :--- | ---: | ---: | ---: | ---: |
| `dq_validation_5k` | 5,000 | 3.14 | 1,592,356.69 | 100.0% |
| `dq_validation_50k` | 50,000 | 36.53 | 1,368,738.02 | 100.0% |

---

## 5. Streaming Micro-Batch Processing (2,000 Events)

| Experiment | Engine | Events | Duration (ms) | Throughput (events/s) | Notes |
| :--- | :--- | ---: | ---: | ---: | :--- |
| `streaming_produce_2k` | `local_stream_broker` | 2,000 | 11.54 | 173,310.23 | JSONL append with offsets |
| `streaming_consume_2k` | `local_stream_consumer` | 2,000 | 192.06 | 10,413.41 | 1,896 valid, 104 DLQ |

---

## 6. Fault Injection & Checkpoint Recovery (`ecommerce_lakehouse_etl`)

| Experiment | Engine | Records Out | Duration (ms) | Notes |
| :--- | :--- | ---: | ---: | :--- |
| `pipeline_full_etl` | `dag_runner_pyspark` | 15,450 | 3,233.48 | Executed all 6 DAG tasks |
| `pipeline_checkpoint_recovery` | `recovery_engine` | 15,450 | 590.94 | Skipped 5 succeeded tasks (**81.72% time saved**) |
