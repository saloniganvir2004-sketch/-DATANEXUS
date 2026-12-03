"""Lakehouse storage manager supporting Bronze, Silver, and Gold layers."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import select
from sqlalchemy.engine import Engine

from datanexus.core.config import get_settings
from datanexus.core.exceptions import ResourceNotFoundError, StorageError
from datanexus.core.logging import get_logger
from datanexus.core.security import resolve_safe_path, validate_identifier
from datanexus.db.engine import get_engine, get_session
from datanexus.db.models import LakehouseAsset

LayerType = Literal["bronze", "silver", "gold", "dlq"]
logger = get_logger("storage.lakehouse")


def _dir_size_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


class LakehouseStorage:
    """Manages Bronze, Silver, Gold, and DLQ storage in Parquet/JSON/CSV and PostgreSQL."""

    def __init__(
        self, root_path: Path | None = None, engine: Engine | None = None
    ) -> None:
        settings = get_settings()
        self.root_path = (root_path or settings.lakehouse_path).resolve()
        self.engine = engine or get_engine()
        for layer in ("bronze", "silver", "gold", "dlq", "checkpoints", "stream_queue"):
            (self.root_path / layer).mkdir(parents=True, exist_ok=True)

    def dataset_dir(self, layer: LayerType, dataset_name: str) -> Path:
        safe_name = validate_identifier(dataset_name, label="dataset_name")
        return resolve_safe_path(self.root_path / layer, safe_name)

    def write_dataset(
        self,
        df: pd.DataFrame,
        *,
        layer: LayerType,
        dataset_name: str,
        storage_format: Literal["parquet", "json", "csv"] = "parquet",
        partition_cols: list[str] | None = None,
        sync_postgres: bool = True,
        mode: Literal["overwrite", "append"] = "overwrite",
    ) -> dict[str, Any]:
        """Persist a DataFrame to the lakehouse layer and optionally sync to PostgreSQL."""
        safe_name = validate_identifier(dataset_name, label="dataset_name")
        target_dir = self.dataset_dir(layer, safe_name)
        target_dir.mkdir(parents=True, exist_ok=True)

        partition_cols = [c for c in (partition_cols or []) if c in df.columns]
        pg_table = f"{layer}_{safe_name}"

        try:
            if storage_format == "parquet":
                table = pa.Table.from_pandas(df, preserve_index=False)
                if partition_cols:
                    pq.write_to_dataset(
                        table,
                        root_path=str(target_dir),
                        partition_cols=partition_cols,
                        existing_data_behavior=(
                            "overwrite_or_ignore"
                            if mode == "append"
                            else "delete_matching"
                        ),
                    )
                    storage_path = target_dir
                else:
                    file_path = target_dir / f"{safe_name}.parquet"
                    if mode == "append" and file_path.exists():
                        existing_df = pd.read_parquet(file_path)
                        combined = pd.concat([existing_df, df], ignore_index=True)
                        table = pa.Table.from_pandas(combined, preserve_index=False)
                    pq.write_table(table, file_path, compression="snappy")
                    storage_path = file_path
            elif storage_format == "json":
                file_path = target_dir / f"{safe_name}.json"
                df.to_json(file_path, orient="records", indent=2, date_format="iso")
                storage_path = file_path
            elif storage_format == "csv":
                file_path = target_dir / f"{safe_name}.csv"
                df.to_csv(file_path, index=False)
                storage_path = file_path
            else:
                raise StorageError(f"Unsupported storage format: {storage_format}")

            if sync_postgres and layer != "dlq":
                if_exists = "append" if mode == "append" else "replace"
                df.to_sql(
                    pg_table,
                    self.engine,
                    if_exists=if_exists,
                    index=False,
                    method="multi",
                    chunksize=1000,
                )

            partitions = self.list_partitions(layer, safe_name)
            total_rows = (
                len(self.read_dataset(layer, safe_name))
                if mode == "append"
                else len(df)
            )
            size_bytes = _dir_size_bytes(target_dir)
            schema_json = {col: str(dtype) for col, dtype in df.dtypes.items()}

            if layer != "dlq":
                self._upsert_asset_metadata(
                    layer=layer,
                    dataset_name=safe_name,
                    storage_format=storage_format,
                    storage_path=str(storage_path),
                    pg_table_name=pg_table if sync_postgres else None,
                    row_count=total_rows,
                    size_bytes=size_bytes,
                    partition_columns=partition_cols,
                    partitions_count=len(partitions),
                    schema_json=schema_json,
                )

            logger.info(
                "lakehouse_write_complete",
                layer=layer,
                dataset=safe_name,
                rows=len(df),
                format=storage_format,
                partitions=len(partitions),
            )
            return {
                "asset_id": f"{layer}.{safe_name}",
                "layer": layer,
                "dataset_name": safe_name,
                "storage_format": storage_format,
                "storage_path": str(storage_path),
                "pg_table_name": pg_table if sync_postgres else None,
                "row_count": total_rows,
                "size_bytes": size_bytes,
                "partition_columns": partition_cols,
                "partitions_count": len(partitions),
            }
        except Exception as exc:
            if isinstance(exc, StorageError):
                raise
            raise StorageError(
                f"Failed writing dataset '{layer}.{safe_name}': {exc}"
            ) from exc

    def read_dataset(
        self, layer: LayerType, dataset_name: str, *, limit: int | None = None
    ) -> pd.DataFrame:
        """Read dataset from Parquet, JSON, or CSV in the specified lakehouse layer."""
        safe_name = validate_identifier(dataset_name, label="dataset_name")
        target_dir = self.dataset_dir(layer, safe_name)
        if not target_dir.exists():
            raise ResourceNotFoundError(
                f"Lakehouse dataset '{layer}.{safe_name}' not found."
            )

        parquet_files = list(target_dir.rglob("*.parquet"))
        if parquet_files:
            df = pd.read_parquet(target_dir)
        elif (target_dir / f"{safe_name}.json").exists():
            df = pd.read_json(target_dir / f"{safe_name}.json")
        elif (target_dir / f"{safe_name}.csv").exists():
            df = pd.read_csv(target_dir / f"{safe_name}.csv")
        else:
            raise ResourceNotFoundError(
                f"No readable data files found for '{layer}.{safe_name}'."
            )

        return df.head(limit) if limit is not None else df

    def list_partitions(self, layer: LayerType, dataset_name: str) -> list[str]:
        """List Hive-style partition paths under a dataset directory."""
        target_dir = self.dataset_dir(layer, dataset_name)
        if not target_dir.exists():
            return []
        partitions = sorted(
            {
                str(p.parent.relative_to(target_dir))
                for p in target_dir.rglob("*.parquet")
                if p.parent != target_dir
            }
        )
        return partitions

    def register_external_write(
        self,
        *,
        layer: LayerType,
        dataset_name: str,
        storage_format: str,
        storage_path: Path,
        pg_table_name: str | None,
        row_count: int,
        partition_columns: list[str],
        schema_json: dict[str, str],
    ) -> dict[str, Any]:
        """Register metadata for datasets written directly by PySpark."""
        safe_name = validate_identifier(dataset_name, label="dataset_name")
        partitions = self.list_partitions(layer, safe_name)
        size_bytes = _dir_size_bytes(storage_path)
        self._upsert_asset_metadata(
            layer=layer,
            dataset_name=safe_name,
            storage_format=storage_format,
            storage_path=str(storage_path),
            pg_table_name=pg_table_name,
            row_count=row_count,
            size_bytes=size_bytes,
            partition_columns=partition_columns,
            partitions_count=len(partitions),
            schema_json=schema_json,
        )
        return {
            "asset_id": f"{layer}.{safe_name}",
            "layer": layer,
            "dataset_name": safe_name,
            "row_count": row_count,
            "size_bytes": size_bytes,
            "partitions_count": len(partitions),
        }

    def list_assets(self, layer: str | None = None) -> list[dict[str, Any]]:
        """List registered lakehouse assets from PostgreSQL metadata."""
        with get_session() as session:
            stmt = select(LakehouseAsset).order_by(
                LakehouseAsset.layer, LakehouseAsset.dataset_name
            )
            if layer:
                stmt = stmt.where(LakehouseAsset.layer == layer)
            rows = session.scalars(stmt).all()
            return [
                {
                    "asset_id": r.asset_id,
                    "layer": r.layer,
                    "dataset_name": r.dataset_name,
                    "storage_format": r.storage_format,
                    "storage_path": r.storage_path,
                    "pg_table_name": r.pg_table_name,
                    "row_count": r.row_count,
                    "size_bytes": r.size_bytes,
                    "partition_columns": r.partition_columns,
                    "partitions_count": r.partitions_count,
                    "schema_json": r.schema_json,
                    "freshness_at": r.freshness_at.isoformat()
                    if r.freshness_at
                    else None,
                    "updated_at": r.updated_at.isoformat() if r.updated_at else None,
                }
                for r in rows
            ]

    def _upsert_asset_metadata(
        self,
        *,
        layer: str,
        dataset_name: str,
        storage_format: str,
        storage_path: str,
        pg_table_name: str | None,
        row_count: int,
        size_bytes: int,
        partition_columns: list[str],
        partitions_count: int,
        schema_json: dict[str, str],
    ) -> None:
        asset_id = f"{layer}.{dataset_name}"
        now = datetime.now(UTC)
        with get_session() as session:
            existing = session.get(LakehouseAsset, asset_id)
            if existing is None:
                existing = LakehouseAsset(
                    asset_id=asset_id,
                    layer=layer,
                    dataset_name=dataset_name,
                    storage_format=storage_format,
                    storage_path=storage_path,
                    pg_table_name=pg_table_name,
                    row_count=row_count,
                    size_bytes=size_bytes,
                    partition_columns=partition_columns,
                    partitions_count=partitions_count,
                    schema_json=schema_json,
                    freshness_at=now,
                    updated_at=now,
                )
                session.add(existing)
            else:
                existing.storage_format = storage_format
                existing.storage_path = storage_path
                existing.pg_table_name = pg_table_name
                existing.row_count = row_count
                existing.size_bytes = size_bytes
                existing.partition_columns = partition_columns
                existing.partitions_count = partitions_count
                existing.schema_json = schema_json
                existing.freshness_at = now
                existing.updated_at = now
