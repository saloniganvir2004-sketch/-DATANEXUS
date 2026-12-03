"""Data ingestion, file upload, schema inspection, and batch history endpoints."""

from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import APIRouter, File, Form, UploadFile
from pydantic import BaseModel, Field
from sqlalchemy import desc, select

from datanexus.core.config import get_settings
from datanexus.core.exceptions import SecurityViolationError, ValidationError
from datanexus.core.security import (
    resolve_safe_path,
    sanitize_filename,
    validate_identifier,
)
from datanexus.db.engine import get_session
from datanexus.db.models import IngestionBatch
from datanexus.ingestion.engine import IngestionEngine
from datanexus.sources.csv_source import CSVSourceConnector
from datanexus.sources.json_source import JSONSourceConnector
from datanexus.sources.postgres_source import PostgresSourceConnector
from datanexus.sources.rest_source import RestAPISourceConnector

router = APIRouter(prefix="/ingestion", tags=["ingestion"])


class IngestSourceRequest(BaseModel):
    source_type: Literal["csv", "json", "postgres", "rest_api"]
    source_target: str = Field(
        ..., description="Filename in raw_samples/uploads, PG table, or HTTP URL"
    )
    dataset_name: str
    mode: Literal["batch", "incremental"] = "batch"
    watermark_column: str | None = None
    dedup_keys: list[str] | None = None
    allow_schema_evolution: bool = True


@router.get("/samples")
async def list_available_sources() -> dict[str, list[dict[str, Any]]]:
    settings = get_settings()
    samples = [
        {"name": p.name, "size_bytes": p.stat().st_size, "location": "raw_samples"}
        for p in sorted(settings.raw_samples_path.iterdir())
        if p.is_file()
    ]
    uploads = [
        {"name": p.name, "size_bytes": p.stat().st_size, "location": "uploads"}
        for p in sorted(settings.upload_path.iterdir())
        if p.is_file() and not p.name.startswith(".")
    ]
    return {"raw_samples": samples, "uploads": uploads}


@router.post("/upload")
async def upload_dataset(
    file: Annotated[UploadFile, File()],
    dataset_name: str = Form(...),
    mode: Literal["batch", "incremental"] = Form("batch"),
    watermark_column: str | None = Form(None),
) -> dict[str, Any]:
    settings = get_settings()
    safe_dataset = validate_identifier(dataset_name, label="dataset_name")
    safe_filename = sanitize_filename(
        file.filename or "upload.csv",
        allowed_extensions={".csv", ".json", ".ndjson", ".jsonl"},
    )

    content = await file.read()
    max_bytes = settings.datanexus_max_upload_mb * 1024 * 1024
    if len(content) > max_bytes:
        raise SecurityViolationError(
            f"Upload exceeds maximum limit of {settings.datanexus_max_upload_mb} MB."
        )
    if len(content) == 0:
        raise ValidationError("Uploaded file is empty.")

    dest_path = resolve_safe_path(settings.upload_path, safe_filename)
    dest_path.write_bytes(content)

    ext = dest_path.suffix.lower()
    connector = (
        CSVSourceConnector(dest_path, source_name=f"upload:{safe_filename}")
        if ext == ".csv"
        else JSONSourceConnector(dest_path, source_name=f"upload:{safe_filename}")
    )
    ingest_result = IngestionEngine().ingest(
        connector,
        dataset_name=safe_dataset,
        mode=mode,
        watermark_column=watermark_column or None,
    )
    return {
        "uploaded_file": safe_filename,
        "bytes": len(content),
        "ingestion": ingest_result,
    }


@router.post("/run")
async def run_ingestion(req: IngestSourceRequest) -> dict[str, Any]:
    settings = get_settings()
    safe_dataset = validate_identifier(req.dataset_name, label="dataset_name")

    if req.source_type in {"csv", "json"}:
        safe_name = sanitize_filename(req.source_target)
        candidate_raw = settings.raw_samples_path / safe_name
        target_path: Path = (
            candidate_raw
            if candidate_raw.exists()
            else resolve_safe_path(settings.upload_path, safe_name)
        )
        connector = (
            CSVSourceConnector(target_path)
            if req.source_type == "csv"
            else JSONSourceConnector(target_path)
        )
    elif req.source_type == "postgres":
        connector = PostgresSourceConnector(req.source_target)
    else:
        connector = RestAPISourceConnector(req.source_target)

    return IngestionEngine().ingest(
        connector,
        dataset_name=safe_dataset,
        mode=req.mode,
        watermark_column=req.watermark_column,
        dedup_keys=req.dedup_keys,
        allow_schema_evolution=req.allow_schema_evolution,
    )


@router.get("/batches")
async def list_ingestion_batches(limit: int = 40) -> list[dict[str, Any]]:
    with get_session() as session:
        rows = session.scalars(
            select(IngestionBatch)
            .order_by(desc(IngestionBatch.created_at))
            .limit(min(limit, 200))
        ).all()
        return [
            {
                "batch_id": b.batch_id,
                "run_id": b.run_id,
                "source_name": b.source_name,
                "source_type": b.source_type,
                "mode": b.mode,
                "dataset_name": b.dataset_name,
                "schema_version": b.schema_version,
                "schema_json": b.schema_json,
                "records_read": b.records_read,
                "records_ingested": b.records_ingested,
                "duplicates_skipped": b.duplicates_skipped,
                "watermark_column": b.watermark_column,
                "watermark_value": b.watermark_value,
                "bronze_path": b.bronze_path,
                "status": b.status,
                "created_at": b.created_at.isoformat() if b.created_at else None,
            }
            for b in rows
        ]
