"""Pipeline registry, execution, backfill, and run history endpoints."""

from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel, Field
from sqlalchemy import desc, select

from datanexus.core.exceptions import ResourceNotFoundError
from datanexus.db.engine import get_session
from datanexus.db.models import PipelineDefinition, PipelineRun, TaskExecution
from datanexus.orchestration.pipelines import run_registered_pipeline

router = APIRouter(prefix="/pipelines", tags=["pipelines"])


class RunPipelineRequest(BaseModel):
    trigger_type: str = Field(default="manual")
    inject_failure_task: str | None = Field(default=None)
    params: dict[str, Any] = Field(default_factory=dict)


class BackfillRequest(BaseModel):
    partitions: list[str] = Field(default_factory=lambda: ["2026-11-23", "2026-11-24"])


@router.get("")
async def list_pipelines() -> list[dict[str, Any]]:
    with get_session() as session:
        rows = session.scalars(
            select(PipelineDefinition).order_by(PipelineDefinition.name)
        ).all()
        return [
            {
                "name": p.name,
                "display_name": p.display_name,
                "description": p.description,
                "version_tag": p.version_tag,
                "schedule_cron": p.schedule_cron,
                "dag_spec": p.dag_spec,
                "retry_policy": p.retry_policy,
                "is_active": p.is_active,
            }
            for p in rows
        ]


@router.post("/{pipeline_name}/run")
async def trigger_pipeline(
    pipeline_name: str, req: RunPipelineRequest
) -> dict[str, Any]:
    return run_registered_pipeline(
        pipeline_name,
        trigger_type=req.trigger_type,
        params=req.params,
        inject_failure_task=req.inject_failure_task,
    )


@router.post("/{pipeline_name}/backfill")
async def backfill_pipeline(pipeline_name: str, req: BackfillRequest) -> dict[str, Any]:
    runs = []
    for part in req.partitions[:5]:
        res = run_registered_pipeline(
            pipeline_name,
            trigger_type="backfill",
            params={"backfill_partition": part},
        )
        runs.append(res)
    return {
        "pipeline_name": pipeline_name,
        "partitions": req.partitions[:5],
        "runs": runs,
    }


@router.get("/runs")
async def list_runs(limit: int = 40) -> list[dict[str, Any]]:
    with get_session() as session:
        rows = session.scalars(
            select(PipelineRun)
            .order_by(desc(PipelineRun.started_at))
            .limit(min(limit, 200))
        ).all()
        return [
            {
                "run_id": r.run_id,
                "pipeline_name": r.pipeline_name,
                "trigger_type": r.trigger_type,
                "status": r.status,
                "started_at": r.started_at.isoformat() if r.started_at else None,
                "finished_at": r.finished_at.isoformat() if r.finished_at else None,
                "duration_ms": r.duration_ms,
                "records_in": r.records_in,
                "records_out": r.records_out,
                "records_rejected": r.records_rejected,
                "quality_score": r.quality_score,
                "error_message": r.error_message,
            }
            for r in rows
        ]


@router.get("/runs/{run_id}")
async def get_run_details(run_id: str) -> dict[str, Any]:
    with get_session() as session:
        run = session.get(PipelineRun, run_id)
        if run is None:
            raise ResourceNotFoundError(f"Pipeline run '{run_id}' not found.")
        tasks = session.scalars(
            select(TaskExecution)
            .where(TaskExecution.run_id == run_id)
            .order_by(TaskExecution.id)
        ).all()
        return {
            "run_id": run.run_id,
            "pipeline_name": run.pipeline_name,
            "trigger_type": run.trigger_type,
            "status": run.status,
            "started_at": run.started_at.isoformat() if run.started_at else None,
            "finished_at": run.finished_at.isoformat() if run.finished_at else None,
            "duration_ms": run.duration_ms,
            "records_in": run.records_in,
            "records_out": run.records_out,
            "records_rejected": run.records_rejected,
            "quality_score": run.quality_score,
            "error_message": run.error_message,
            "tasks": [
                {
                    "task_name": t.task_name,
                    "depends_on": t.depends_on,
                    "status": t.status,
                    "attempt": t.attempt,
                    "duration_ms": t.duration_ms,
                    "records_processed": t.records_processed,
                    "checkpoint_key": t.checkpoint_key,
                    "error_message": t.error_message,
                    "logs": t.logs,
                }
                for t in tasks
            ],
        }
