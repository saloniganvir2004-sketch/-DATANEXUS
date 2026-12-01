"""DuckDB and PostgreSQL SQL transformation & partition pruning engine."""

import time
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from datanexus.core.exceptions import ProcessingError
from datanexus.storage.lakehouse import LakehouseStorage


class SQLProcessingEngine:
    """Runs analytical SQL queries and partition pruning experiments with DuckDB."""

    def __init__(self, storage: LakehouseStorage | None = None) -> None:
        self.storage = storage or LakehouseStorage()

    def run_sql_aggregation_comparison(
        self, *, dataset_name: str = "orders_clean", layer: str = "silver"
    ) -> dict[str, Any]:
        """Run revenue aggregation via DuckDB SQL over Parquet and return timing + sample."""
        dataset_dir = self.storage.dataset_dir(layer, dataset_name)  # type: ignore[arg-type]
        if not dataset_dir.exists():
            raise ProcessingError(f"Dataset '{layer}.{dataset_name}' not found.")

        parquet_glob = str(dataset_dir / "**" / "*.parquet")
        t0 = time.perf_counter()
        con = duckdb.connect(database=":memory:")
        try:
            query = f"""
                SELECT
                    status,
                    COUNT(*) AS order_count,
                    ROUND(SUM(total_amount), 2) AS total_revenue,
                    ROUND(AVG(total_amount), 2) AS avg_order_value
                FROM read_parquet('{parquet_glob}', hive_partitioning=true)
                GROUP BY status
                ORDER BY total_revenue DESC
            """
            res_df = con.execute(query).fetchdf()
            total_rows = int(
                con.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{parquet_glob}', hive_partitioning=true)"
                ).fetchone()[0]
            )
        finally:
            con.close()

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {
            "engine": "duckdb_sql",
            "dataset": f"{layer}.{dataset_name}",
            "rows_scanned": total_rows,
            "duration_ms": elapsed_ms,
            "throughput_rps": round(total_rows / max(elapsed_ms / 1000.0, 0.001), 2),
            "results": res_df.to_dict(orient="records"),
        }

    def run_partition_pruning_experiment(
        self,
        *,
        dataset_name: str = "orders_clean",
        layer: str = "silver",
        target_partition_value: str | None = None,
    ) -> dict[str, Any]:
        """Compare selective filter latency on partitioned vs unpartitioned Parquet."""
        dataset_dir = self.storage.dataset_dir(layer, dataset_name)  # type: ignore[arg-type]
        if not dataset_dir.exists():
            raise ProcessingError(f"Dataset '{layer}.{dataset_name}' not found.")

        partitions = self.storage.list_partitions(layer, dataset_name)  # type: ignore[arg-type]
        df = self.storage.read_dataset(layer, dataset_name)  # type: ignore[arg-type]
        if df.empty or "order_date" not in df.columns:
            raise ProcessingError("Dataset must contain 'order_date' for partition pruning test.")

        filter_val = target_partition_value or str(df["order_date"].dropna().iloc[0])

        # Write a temporary unpartitioned single-file baseline in benchmarks/tmp_unpart
        tmp_unpart_dir = self.storage.root_path / "checkpoints" / "_unpartitioned_baseline"
        tmp_unpart_dir.mkdir(parents=True, exist_ok=True)
        unpart_file = tmp_unpart_dir / f"{dataset_name}.parquet"
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), unpart_file)

        con = duckdb.connect(database=":memory:")
        try:
            part_glob = str(dataset_dir / "**" / "*.parquet")
            t_part_start = time.perf_counter()
            part_rows = con.execute(
                f"SELECT COUNT(*), ROUND(SUM(total_amount), 2) "
                f"FROM read_parquet('{part_glob}', hive_partitioning=true) "
                f"WHERE order_date = ?",
                [filter_val],
            ).fetchone()
            part_ms = round((time.perf_counter() - t_part_start) * 1000.0, 3)

            t_unpart_start = time.perf_counter()
            unpart_rows = con.execute(
                f"SELECT COUNT(*), ROUND(SUM(total_amount), 2) "
                f"FROM read_parquet('{unpart_file}') "
                f"WHERE order_date = ?",
                [filter_val],
            ).fetchone()
            unpart_ms = round((time.perf_counter() - t_unpart_start) * 1000.0, 3)
        finally:
            con.close()

        speedup = round(unpart_ms / max(part_ms, 0.001), 2)
        return {
            "dataset": f"{layer}.{dataset_name}",
            "total_rows": int(len(df)),
            "total_partitions": len(partitions),
            "filter_column": "order_date",
            "filter_value": filter_val,
            "matched_rows": int(part_rows[0]),
            "matched_revenue": float(part_rows[1] or 0.0),
            "partitioned_scan_ms": part_ms,
            "unpartitioned_scan_ms": unpart_ms,
            "speedup_factor": speedup,
            "files_pruned": max(0, len(partitions) - 1),
        }
