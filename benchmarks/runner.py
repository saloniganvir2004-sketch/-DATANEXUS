"""Reproducible benchmarking framework executing real Spark, DuckDB, Pandas, Streaming, DQ, and Recovery experiments."""

import json
import os
import platform
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

from datanexus.core.config import get_settings
from datanexus.core.logging import get_logger
from datanexus.db.engine import get_session
from datanexus.db.models import BenchmarkResult
from datanexus.orchestration.pipelines import run_registered_pipeline
from datanexus.processing.spark_session import get_spark_session
from datanexus.quality.engine import DataQualityEngine
from datanexus.quality.rules import QualityRuleSpec
from datanexus.recovery.engine import RecoveryEngine
from datanexus.storage.lakehouse import LakehouseStorage
from datanexus.streaming.broker import LocalEventBroker
from datanexus.streaming.consumer import StreamConsumer
from datanexus.streaming.producer import StreamProducer

logger = get_logger("benchmarks.runner")


def _process_memory_mb() -> float:
    return round(psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024), 2)


def _generate_synthetic_orders(n_rows: int, seed: int = 123) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    base_date = datetime(2026, 11, 1, tzinfo=UTC)
    day_offsets = rng.integers(0, 14, size=n_rows)
    dates = [
        (base_date + timedelta(days=int(d))).strftime("%Y-%m-%d") for d in day_offsets
    ]
    return pd.DataFrame(
        {
            "order_id": [f"BENCH-{i}" for i in range(n_rows)],
            "customer_id": [
                f"CUST-{1000 + int(x)}" for x in rng.integers(1, 501, size=n_rows)
            ],
            "region": rng.choice(
                ["apac-jp", "apac-sg", "us-east", "eu-central"], size=n_rows
            ),
            "category": rng.choice(
                ["Cloud Hardware", "Industrial IoT", "Analytics SaaS", "Networking"],
                size=n_rows,
            ),
            "status": rng.choice(["completed", "shipped", "pending"], size=n_rows),
            "quantity": rng.integers(1, 10, size=n_rows),
            "unit_price": np.round(rng.uniform(20.0, 1500.0, size=n_rows), 2),
            "order_date": dates,
        }
    )


def _save_benchmark_record(
    *,
    experiment_name: str,
    category: str,
    engine: str,
    dataset_size: int,
    duration_ms: float,
    throughput_rps: float,
    memory_mb: float,
    metrics_json: dict[str, Any],
) -> dict[str, Any]:
    with get_session() as session:
        session.add(
            BenchmarkResult(
                experiment_name=experiment_name,
                category=category,
                engine=engine,
                dataset_size=dataset_size,
                duration_ms=duration_ms,
                throughput_rps=throughput_rps,
                memory_mb=memory_mb,
                metrics_json=metrics_json,
            )
        )
    return {
        "experiment_name": experiment_name,
        "category": category,
        "engine": engine,
        "dataset_size": dataset_size,
        "duration_ms": duration_ms,
        "throughput_rps": throughput_rps,
        "memory_mb": memory_mb,
        "metrics": metrics_json,
    }


def run_all_benchmarks(*, include_large: bool = True) -> dict[str, Any]:
    """Execute the full reproducible benchmark suite and persist results."""
    settings = get_settings()
    spark = get_spark_session("DATANEXUS-Benchmark")
    records: list[dict[str, Any]] = []

    sizes = [("small", 5_000), ("medium", 50_000)]
    if include_large:
        sizes.append(("large", 200_000))

    with tempfile.TemporaryDirectory(prefix="dn_bench_") as tmp:
        tmp_path = Path(tmp)

        # 1. Batch Processing: Pandas vs DuckDB SQL vs PySpark across dataset scales
        for label, n_rows in sizes:
            df = _generate_synthetic_orders(n_rows)
            parquet_path = tmp_path / f"orders_{label}.parquet"
            pq.write_table(pa.Table.from_pandas(df, preserve_index=False), parquet_path)

            # Pandas
            t0 = time.perf_counter()
            pdf = pd.read_parquet(parquet_path)
            pdf["total_amount"] = pdf["quantity"] * pdf["unit_price"]
            _ = pdf.groupby(["region", "category"], as_index=False).agg(
                orders=("order_id", "count"), revenue=("total_amount", "sum")
            )
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            records.append(
                _save_benchmark_record(
                    experiment_name=f"batch_agg_{label}",
                    category="batch_scaling",
                    engine="pandas",
                    dataset_size=n_rows,
                    duration_ms=dur,
                    throughput_rps=round(n_rows / max(dur / 1000.0, 0.001), 2),
                    memory_mb=_process_memory_mb(),
                    metrics_json={"scale": label},
                )
            )

            # DuckDB SQL
            t0 = time.perf_counter()
            con = duckdb.connect(":memory:")
            con.execute(
                f"SELECT region, category, COUNT(*) AS orders, SUM(quantity * unit_price) AS revenue "
                f"FROM read_parquet('{parquet_path}') GROUP BY region, category"
            ).fetchall()
            con.close()
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            records.append(
                _save_benchmark_record(
                    experiment_name=f"batch_agg_{label}",
                    category="batch_scaling",
                    engine="duckdb_sql",
                    dataset_size=n_rows,
                    duration_ms=dur,
                    throughput_rps=round(n_rows / max(dur / 1000.0, 0.001), 2),
                    memory_mb=_process_memory_mb(),
                    metrics_json={"scale": label},
                )
            )

            # PySpark
            t0 = time.perf_counter()
            sdf = spark.read.parquet(str(parquet_path))
            _ = (
                sdf.withColumn("total_amount", F.col("quantity") * F.col("unit_price"))
                .groupBy("region", "category")
                .agg(
                    F.count("order_id").alias("orders"),
                    F.sum("total_amount").alias("revenue"),
                )
                .collect()
            )
            dur = round((time.perf_counter() - t0) * 1000.0, 2)
            records.append(
                _save_benchmark_record(
                    experiment_name=f"batch_agg_{label}",
                    category="batch_scaling",
                    engine="pyspark",
                    dataset_size=n_rows,
                    duration_ms=dur,
                    throughput_rps=round(n_rows / max(dur / 1000.0, 0.001), 2),
                    memory_mb=_process_memory_mb(),
                    metrics_json={"scale": label, "spark_version": spark.version},
                )
            )

        # 2. Partitioned vs Non-Partitioned Parquet Scan (100,000 rows)
        part_rows = 100_000
        part_df = _generate_synthetic_orders(part_rows, seed=99)
        part_dir = tmp_path / "orders_partitioned"
        unpart_file = tmp_path / "orders_unpartitioned.parquet"
        table = pa.Table.from_pandas(part_df, preserve_index=False)
        pq.write_to_dataset(
            table, root_path=str(part_dir), partition_cols=["order_date"]
        )
        pq.write_table(table, unpart_file)
        target_date = "2026-11-07"

        con = duckdb.connect(":memory:")
        t0 = time.perf_counter()
        con.execute(
            f"SELECT COUNT(*), SUM(quantity * unit_price) "
            f"FROM read_parquet('{unpart_file}') WHERE order_date = ?",
            [target_date],
        ).fetchone()
        unpart_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        t0 = time.perf_counter()
        con.execute(
            f"SELECT COUNT(*), SUM(quantity * unit_price) "
            f"FROM read_parquet('{part_dir}/**/*.parquet', hive_partitioning=true) WHERE order_date = ?",
            [target_date],
        ).fetchone()
        part_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        con.close()

        records.append(
            _save_benchmark_record(
                experiment_name="partition_pruning_unpartitioned",
                category="partition_pruning",
                engine="duckdb_parquet",
                dataset_size=part_rows,
                duration_ms=unpart_ms,
                throughput_rps=round(part_rows / max(unpart_ms / 1000.0, 0.001), 2),
                memory_mb=_process_memory_mb(),
                metrics_json={"partitioned": False, "target_date": target_date},
            )
        )
        records.append(
            _save_benchmark_record(
                experiment_name="partition_pruning_hive",
                category="partition_pruning",
                engine="duckdb_parquet",
                dataset_size=part_rows,
                duration_ms=part_ms,
                throughput_rps=round(part_rows / max(part_ms / 1000.0, 0.001), 2),
                memory_mb=_process_memory_mb(),
                metrics_json={
                    "partitioned": True,
                    "target_date": target_date,
                    "speedup_vs_unpartitioned": round(
                        unpart_ms / max(part_ms, 0.001), 2
                    ),
                },
            )
        )

        # 3. Incremental vs Full-Load Ingestion Comparison (10k vs 1k delta)
        full_df = _generate_synthetic_orders(10_000, seed=7)
        inc_df = full_df.tail(1_000).copy()
        t0 = time.perf_counter()
        pq.write_table(
            pa.Table.from_pandas(full_df, preserve_index=False),
            tmp_path / "full_load.parquet",
        )
        full_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        t0 = time.perf_counter()
        pq.write_table(
            pa.Table.from_pandas(inc_df, preserve_index=False),
            tmp_path / "inc_load.parquet",
        )
        inc_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        records.append(
            _save_benchmark_record(
                experiment_name="ingestion_full_load_10k",
                category="incremental_vs_full",
                engine="pyarrow_parquet",
                dataset_size=10_000,
                duration_ms=full_ms,
                throughput_rps=round(10_000 / max(full_ms / 1000.0, 0.001), 2),
                memory_mb=_process_memory_mb(),
                metrics_json={"mode": "full_load"},
            )
        )
        records.append(
            _save_benchmark_record(
                experiment_name="ingestion_incremental_1k_delta",
                category="incremental_vs_full",
                engine="pyarrow_parquet",
                dataset_size=1_000,
                duration_ms=inc_ms,
                throughput_rps=round(1_000 / max(inc_ms / 1000.0, 0.001), 2),
                memory_mb=_process_memory_mb(),
                metrics_json={
                    "mode": "incremental",
                    "latency_reduction_pct": round(
                        (1 - inc_ms / max(full_ms, 0.001)) * 100.0, 2
                    ),
                },
            )
        )

        # 4. Data Quality Validation Performance (5k & 50k)
        dq = DataQualityEngine()
        dq_rules = [
            QualityRuleSpec(
                name="order_id_nn", rule_type="not_null", column="order_id"
            ),
            QualityRuleSpec(
                name="order_id_uniq", rule_type="unique", column="order_id"
            ),
            QualityRuleSpec(
                name="qty_range",
                rule_type="numeric_range",
                column="quantity",
                min_value=1,
                max_value=100,
            ),
            QualityRuleSpec(
                name="status_enum",
                rule_type="allowed_values",
                column="status",
                allowed_values=["completed", "shipped", "pending"],
            ),
        ]
        for dq_label, dq_n in [("5k", 5_000), ("50k", 50_000)]:
            dq_df = _generate_synthetic_orders(dq_n, seed=55)
            t0 = time.perf_counter()
            dq_res = dq.validate(
                dq_df,
                dataset_name=f"bench_dq_{dq_label}",
                layer="silver",
                rules=dq_rules,
                persist_report=False,
            )
            dq_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            records.append(
                _save_benchmark_record(
                    experiment_name=f"dq_validation_{dq_label}",
                    category="data_quality",
                    engine="datanexus_dq",
                    dataset_size=dq_n,
                    duration_ms=dq_ms,
                    throughput_rps=round(dq_n / max(dq_ms / 1000.0, 0.001), 2),
                    memory_mb=_process_memory_mb(),
                    metrics_json={
                        "quality_score": dq_res["quality_score"],
                        "rules_evaluated": len(dq_rules),
                    },
                )
            )

        # 5. Streaming Processing Performance (2,000 events)
        bench_broker = LocalEventBroker(base_dir=tmp_path / "stream_bench")
        bench_storage = LakehouseStorage(root_path=tmp_path / "lakehouse_bench")
        producer = StreamProducer(broker=bench_broker)
        consumer = StreamConsumer(broker=bench_broker, storage=bench_storage)
        prod_res = producer.produce_batch(
            count=2_000, topic="bench.stream.events", inject_corrupt_ratio=0.05, seed=77
        )
        cons_res = consumer.consume_microbatch(
            topic="bench.stream.events",
            dlq_topic="bench.stream.dlq",
            max_events=5_000,
            persist_lakehouse=False,
        )
        records.append(
            _save_benchmark_record(
                experiment_name="streaming_produce_2k",
                category="streaming",
                engine="local_stream_broker",
                dataset_size=2_000,
                duration_ms=prod_res["duration_ms"],
                throughput_rps=prod_res["throughput_eps"],
                memory_mb=_process_memory_mb(),
                metrics_json={"phase": "produce"},
            )
        )
        records.append(
            _save_benchmark_record(
                experiment_name="streaming_consume_2k",
                category="streaming",
                engine="local_stream_consumer",
                dataset_size=2_000,
                duration_ms=cons_res["duration_ms"],
                throughput_rps=cons_res["throughput_eps"],
                memory_mb=_process_memory_mb(),
                metrics_json={
                    "events_valid": cons_res["events_valid"],
                    "events_dlq": cons_res["events_dlq"],
                },
            )
        )

    # 6. Fault Injection & Checkpoint Recovery Experiment
    full_run = run_registered_pipeline(
        "ecommerce_lakehouse_etl", trigger_type="benchmark"
    )
    failed_run = run_registered_pipeline(
        "ecommerce_lakehouse_etl",
        trigger_type="fault_injection",
        inject_failure_task="spark_gold_marts",
    )
    t_rec = time.perf_counter()
    rec_res = RecoveryEngine().recover_failed_run(failed_run["run_id"])
    rec_ms = round((time.perf_counter() - t_rec) * 1000.0, 2)

    records.append(
        _save_benchmark_record(
            experiment_name="pipeline_full_etl",
            category="fault_recovery",
            engine="dag_runner_pyspark",
            dataset_size=full_run["records_out"],
            duration_ms=full_run["duration_ms"],
            throughput_rps=round(
                full_run["records_out"] / max(full_run["duration_ms"] / 1000.0, 0.001),
                2,
            ),
            memory_mb=_process_memory_mb(),
            metrics_json={
                "tasks_executed": len(full_run["tasks"]),
                "status": full_run["status"],
            },
        )
    )
    records.append(
        _save_benchmark_record(
            experiment_name="pipeline_checkpoint_recovery",
            category="fault_recovery",
            engine="recovery_engine",
            dataset_size=full_run["records_out"],
            duration_ms=rec_ms,
            throughput_rps=round(
                full_run["records_out"] / max(rec_ms / 1000.0, 0.001), 2
            ),
            memory_mb=_process_memory_mb(),
            metrics_json={
                "failed_task": rec_res["failed_task"],
                "skipped_upstream_tasks": rec_res["skipped_upstream_tasks"],
                "recovery_status": rec_res["status"],
                "time_saved_pct": round(
                    (1 - rec_ms / max(full_run["duration_ms"], 0.001)) * 100.0, 2
                ),
            },
        )
    )

    summary = {
        "generated_at": datetime.now(UTC).isoformat(),
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "total_ram_gb": round(psutil.virtual_memory().total / (1024**3), 2),
            "spark_version": spark.version,
        },
        "results": records,
    }
    out_file = settings.benchmark_results_path / "latest_benchmarks.json"
    out_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info(
        "benchmarks_completed", total_records=len(records), output_file=str(out_file)
    )
    return summary


if __name__ == "__main__":
    from datanexus.db.migrations import run_migrations
    from datanexus.orchestration.pipelines import sync_pipeline_definitions

    run_migrations()
    sync_pipeline_definitions()
    res = run_all_benchmarks(include_large=True)
    print(f"Completed {len(res['results'])} benchmark experiments.")
