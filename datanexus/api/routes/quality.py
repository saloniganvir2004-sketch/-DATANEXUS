"""Data Quality Center endpoints: quality reports, rejected DLQ records, and audits."""

from typing import Any

from fastapi import APIRouter
from sqlalchemy import desc, select

from datanexus.db.engine import get_session
from datanexus.db.models import DataQualityReport, RejectedRecord
from datanexus.orchestration.pipelines import run_registered_pipeline
from datanexus.quality.engine import DataQualityEngine

router = APIRouter(prefix="/quality", tags=["quality"])


@router.get("/reports")
async def list_quality_reports(limit: int = 40) -> list[dict[str, Any]]:
    with get_session() as session:
        rows = session.scalars(
            select(DataQualityReport)
            .order_by(desc(DataQualityReport.created_at))
            .limit(min(limit, 200))
        ).all()
        return [
            {
                "report_id": r.report_id,
                "run_id": r.run_id,
                "dataset_name": r.dataset_name,
                "layer": r.layer,
                "total_records": r.total_records,
                "passed_records": r.passed_records,
                "rejected_records": r.rejected_records,
                "quality_score": r.quality_score,
                "freshness_seconds": r.freshness_seconds,
                "checks": r.checks_json,
                "schema_drift": r.schema_drift_json,
                "created_at": r.created_at.isoformat() if r.created_at else None,
            }
            for r in rows
        ]


@router.get("/rejected")
async def list_rejected_records(limit: int = 100) -> list[dict[str, Any]]:
    with get_session() as session:
        rows = session.scalars(
            select(RejectedRecord)
            .order_by(desc(RejectedRecord.created_at))
            .limit(min(limit, 300))
        ).all()
        return [
            {
                "id": r.id,
                "report_id": r.report_id,
                "run_id": r.run_id,
                "dataset_name": r.dataset_name,
                "layer": r.layer,
                "rule_name": r.rule_name,
                "reason": r.reason,
                "raw_payload": r.raw_payload,
                "quarantine_path": r.quarantine_path,
                "reprocessed": r.reprocessed,
                "created_at": r.created_at.isoformat() if r.created_at else None,
            }
            for r in rows
        ]


@router.post("/audit")
async def run_quality_audit() -> dict[str, Any]:
    return run_registered_pipeline("lakehouse_quality_audit", trigger_type="manual")


@router.get("/dlq/summary")
async def get_dlq_summary() -> dict[str, Any]:
    return DataQualityEngine().dlq_summary()


@router.post("/dlq/replay")
async def replay_dlq_records(
    dataset_name: str = "orders", limit: int = 5000
) -> dict[str, Any]:
    return DataQualityEngine().replay_dlq(dataset_name=dataset_name, limit=limit)
