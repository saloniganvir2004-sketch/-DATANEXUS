"""Multi-source batch and incremental ingestion engine."""

import hashlib
import uuid
from datetime import UTC, datetime
from typing import Any, Literal

import pandas as pd
from sqlalchemy import desc, select

from datanexus.core.exceptions import ResourceNotFoundError, SchemaDriftError
from datanexus.core.logging import get_logger
from datanexus.core.security import validate_identifier
from datanexus.db.engine import get_session
from datanexus.db.models import AuditLog, CheckpointState, IngestionBatch, LineageEdge
from datanexus.ingestion.schema_detector import detect_schema_evolution, infer_schema
from datanexus.sources.base import DataSourceConnector
from datanexus.storage.lakehouse import LakehouseStorage

logger = get_logger("ingestion.engine")


def _compute_row_hashes(
    df: pd.DataFrame, key_columns: list[str] | None = None
) -> pd.Series:
    cols = [c for c in (key_columns or list(df.columns)) if c in df.columns]
    if not cols:
        cols = list(df.columns)
    subset = df[cols].fillna("<NULL>").astype(str)
    return subset.apply(
        lambda row: hashlib.sha256("|".join(row.values).encode("utf-8")).hexdigest(),
        axis=1,
    )


class IngestionEngine:
    """Executes batch and incremental ingestion with schema evolution and deduplication."""

    def __init__(self, storage: LakehouseStorage | None = None) -> None:
        self.storage = storage or LakehouseStorage()

    def ingest(
        self,
        connector: DataSourceConnector,
        *,
        dataset_name: str,
        mode: Literal["batch", "incremental"] = "batch",
        watermark_column: str | None = None,
        dedup_keys: list[str] | None = None,
        allow_schema_evolution: bool = True,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        safe_dataset = validate_identifier(dataset_name, label="dataset_name")
        checkpoint_key = f"ingest:{safe_dataset}:{connector.source_type}"

        since_watermark: str | None = None
        if mode == "incremental":
            with get_session() as session:
                ckpt = session.get(CheckpointState, checkpoint_key)
                if ckpt and ckpt.watermark_value:
                    since_watermark = ckpt.watermark_value
                else:
                    dataset_ckpts = session.scalars(
                        select(CheckpointState).where(
                            CheckpointState.component == "ingestion",
                            CheckpointState.dataset_name == safe_dataset,
                        )
                    ).all()
                    wms = [
                        c.watermark_value for c in dataset_ckpts if c.watermark_value
                    ]
                    if wms:
                        since_watermark = max(wms)

        read_result = connector.read(
            watermark_column=watermark_column,
            since_watermark=since_watermark,
        )
        df = read_result.dataframe.copy()
        records_read = len(df)

        # Load prior schema to detect schema evolution
        previous_schema: dict[str, Any] | None = None
        previous_version = 0
        with get_session() as session:
            last_batch = session.scalars(
                select(IngestionBatch)
                .where(IngestionBatch.dataset_name == safe_dataset)
                .order_by(desc(IngestionBatch.created_at))
                .limit(1)
            ).first()
            if last_batch:
                previous_schema = last_batch.schema_json
                previous_version = last_batch.schema_version

        current_schema = (
            infer_schema(df) if records_read > 0 else (previous_schema or {})
        )
        evolution = detect_schema_evolution(previous_schema, current_schema)
        if evolution["status"] == "breaking_change" and not allow_schema_evolution:
            raise SchemaDriftError(
                f"Breaking schema change detected for '{safe_dataset}'",
                details=evolution,
            )

        schema_version = (
            previous_version + 1
            if previous_schema and evolution["status"] != "compatible"
            else max(previous_version, 1)
        )

        # Deduplication within batch and against existing Bronze layer
        duplicates_skipped = 0
        if records_read > 0:
            df["_dn_record_hash"] = _compute_row_hashes(df, dedup_keys)
            before_intra = len(df)
            df = df.drop_duplicates(subset=["_dn_record_hash"], keep="first").copy()
            duplicates_skipped += before_intra - len(df)

            if mode == "incremental":
                try:
                    existing_bronze = self.storage.read_dataset("bronze", safe_dataset)
                    if "_dn_record_hash" in existing_bronze.columns:
                        existing_hashes = set(
                            existing_bronze["_dn_record_hash"].astype(str)
                        )
                        before_cross = len(df)
                        df = df[
                            ~df["_dn_record_hash"].astype(str).isin(existing_hashes)
                        ].copy()
                        duplicates_skipped += before_cross - len(df)
                except ResourceNotFoundError:
                    pass

            df["_dn_ingested_at"] = datetime.now(UTC).isoformat()
            df["_dn_source"] = read_result.source_name

        records_ingested = len(df)
        batch_id = f"batch_{uuid.uuid4().hex[:12]}"

        bronze_meta: dict[str, Any] = {
            "storage_path": str(self.storage.dataset_dir("bronze", safe_dataset))
        }
        if records_ingested > 0:
            write_mode: Literal["overwrite", "append"] = (
                "append" if mode == "incremental" else "overwrite"
            )
            # Align columns on incremental schema evolution if needed
            if mode == "incremental":
                try:
                    existing_df = self.storage.read_dataset("bronze", safe_dataset)
                    for col in existing_df.columns:
                        if col not in df.columns:
                            df[col] = None
                    for col in df.columns:
                        if col not in existing_df.columns:
                            existing_df[col] = None
                    combined = pd.concat([existing_df, df], ignore_index=True)
                    bronze_meta = self.storage.write_dataset(
                        combined,
                        layer="bronze",
                        dataset_name=safe_dataset,
                        storage_format="parquet",
                        sync_postgres=True,
                        mode="overwrite",
                    )
                except ResourceNotFoundError:
                    bronze_meta = self.storage.write_dataset(
                        df,
                        layer="bronze",
                        dataset_name=safe_dataset,
                        storage_format="parquet",
                        sync_postgres=True,
                        mode=write_mode,
                    )
            else:
                bronze_meta = self.storage.write_dataset(
                    df,
                    layer="bronze",
                    dataset_name=safe_dataset,
                    storage_format="parquet",
                    sync_postgres=True,
                    mode="overwrite",
                )

        effective_wm = read_result.watermark_value or since_watermark
        with get_session() as session:
            session.add(
                IngestionBatch(
                    batch_id=batch_id,
                    run_id=run_id,
                    source_name=read_result.source_name,
                    source_type=read_result.source_type,
                    mode=mode,
                    dataset_name=safe_dataset,
                    schema_version=schema_version,
                    schema_json=current_schema,
                    records_read=records_read,
                    records_ingested=records_ingested,
                    duplicates_skipped=duplicates_skipped,
                    watermark_column=watermark_column,
                    watermark_value=effective_wm,
                    bronze_path=bronze_meta["storage_path"],
                    status="success",
                )
            )
            if effective_wm is not None:
                if mode == "batch":
                    existing_ckpts = session.scalars(
                        select(CheckpointState).where(
                            CheckpointState.component == "ingestion",
                            CheckpointState.dataset_name == safe_dataset,
                        )
                    ).all()
                    for c in existing_ckpts:
                        c.watermark_value = effective_wm
                        c.last_batch_id = batch_id
                ckpt = session.get(CheckpointState, checkpoint_key)
                if ckpt is None:
                    ckpt = CheckpointState(
                        checkpoint_key=checkpoint_key,
                        component="ingestion",
                        dataset_name=safe_dataset,
                        watermark_value=effective_wm,
                        last_batch_id=batch_id,
                        state_json={
                            "source_type": read_result.source_type,
                            "mode": mode,
                        },
                    )
                    session.add(ckpt)
                else:
                    ckpt.watermark_value = effective_wm
                    ckpt.last_batch_id = batch_id

            session.add(
                LineageEdge(
                    run_id=run_id,
                    source_asset=read_result.source_name,
                    source_layer="source",
                    target_asset=f"bronze.{safe_dataset}",
                    target_layer="bronze",
                    transformation_name=f"ingest_{mode}",
                    transformation_type=read_result.source_type,
                    column_mapping={c: c for c in current_schema},
                )
            )
            session.add(
                AuditLog(
                    actor="ingestion_engine",
                    action=f"ingest_{mode}",
                    resource=f"bronze.{safe_dataset}",
                    status="success",
                    details={
                        "batch_id": batch_id,
                        "records_read": records_read,
                        "records_ingested": records_ingested,
                        "duplicates_skipped": duplicates_skipped,
                    },
                )
            )

        logger.info(
            "ingestion_completed",
            batch_id=batch_id,
            dataset=safe_dataset,
            mode=mode,
            records_read=records_read,
            records_ingested=records_ingested,
            duplicates_skipped=duplicates_skipped,
        )
        return {
            "batch_id": batch_id,
            "dataset_name": safe_dataset,
            "source_name": read_result.source_name,
            "source_type": read_result.source_type,
            "mode": mode,
            "schema_version": schema_version,
            "schema_evolution": evolution,
            "records_read": records_read,
            "records_ingested": records_ingested,
            "duplicates_skipped": duplicates_skipped,
            "watermark_value": effective_wm,
            "bronze_path": bronze_meta["storage_path"],
        }
