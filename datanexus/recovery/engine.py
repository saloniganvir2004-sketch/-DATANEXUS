"""Checkpoint-based recovery engine, fault isolation, and pipeline health scoring."""

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import desc, select

from datanexus.core.exceptions import RecoveryError, ResourceNotFoundError
from datanexus.core.logging import get_logger
from datanexus.db.engine import get_session
from datanexus.db.models import (
    AuditLog,
    CheckpointState,
    PipelineRun,
    RecoveryLog,
    RejectedRecord,
    TaskExecution,
)

logger = get_logger("recovery.engine")


class RecoveryEngine:
    """Provides deterministic checkpoint restart, batch isolation, and health diagnostics."""

    def get_failed_runs(self, limit: int = 25) -> list[dict[str, Any]]:
        with get_session() as session:
            runs = session.scalars(
                select(PipelineRun)
                .where(PipelineRun.status.in_(["failed", "partial"]))
                .order_by(desc(PipelineRun.started_at))
                .limit(limit)
            ).all()
            result: list[dict[str, Any]] = []
            for r in runs:
                tasks = session.scalars(
                    select(TaskExecution)
                    .where(TaskExecution.run_id == r.run_id)
                    .order_by(TaskExecution.id)
                ).all()
                failed_tasks = [t.task_name for t in tasks if t.status == "failed"]
                succeeded_tasks = [t.task_name for t in tasks if t.status == "success"]
                result.append(
                    {
                        "run_id": r.run_id,
                        "pipeline_name": r.pipeline_name,
                        "status": r.status,
                        "started_at": r.started_at.isoformat() if r.started_at else None,
                        "error_message": r.error_message,
                        "failed_tasks": failed_tasks,
                        "succeeded_tasks": succeeded_tasks,
                    }
                )
            return result

    def get_checkpoints(self) -> list[dict[str, Any]]:
        with get_session() as session:
            ckpts = session.scalars(
                select(CheckpointState).order_by(desc(CheckpointState.updated_at))
            ).all()
            return [
                {
                    "checkpoint_key": c.checkpoint_key,
                    "component": c.component,
                    "dataset_name": c.dataset_name,
                    "watermark_value": c.watermark_value,
                    "last_offset": c.last_offset,
                    "last_batch_id": c.last_batch_id,
                    "state_json": c.state_json,
                    "updated_at": c.updated_at.isoformat() if c.updated_at else None,
                }
                for c in ckpts
            ]

    def get_recovery_logs(self, limit: int = 50) -> list[dict[str, Any]]:
        with get_session() as session:
            logs = session.scalars(
                select(RecoveryLog).order_by(desc(RecoveryLog.created_at)).limit(limit)
            ).all()
            return [
                {
                    "id": log.id,
                    "run_id": log.run_id,
                    "failed_task": log.failed_task,
                    "strategy": log.strategy,
                    "attempt": log.attempt,
                    "checkpoint_restored": log.checkpoint_restored,
                    "isolated_records": log.isolated_records,
                    "status": log.status,
                    "details": log.details,
                    "created_at": log.created_at.isoformat() if log.created_at else None,
                }
                for log in logs
            ]

    def assess_platform_health(self) -> dict[str, Any]:
        """Compute deterministic platform health from recent pipeline execution history."""
        with get_session() as session:
            recent_runs = session.scalars(
                select(PipelineRun).order_by(desc(PipelineRun.started_at)).limit(30)
            ).all()
            dlq_count = len(
                session.scalars(
                    select(RejectedRecord.id).where(RejectedRecord.reprocessed.is_(False))
                ).all()
            )
            checkpoints_count = len(session.scalars(select(CheckpointState.checkpoint_key)).all())

        total = len(recent_runs)
        if total == 0:
            return {
                "health_status": "idle",
                "health_score": 100.0,
                "total_recent_runs": 0,
                "failed_runs": 0,
                "recovered_runs": 0,
                "unprocessed_dlq_records": dlq_count,
                "active_checkpoints": checkpoints_count,
            }

        failed = sum(1 for r in recent_runs if r.status == "failed")
        recovered = sum(1 for r in recent_runs if r.status == "recovered")
        succeeded = sum(1 for r in recent_runs if r.status in {"success", "recovered"})
        success_rate = (succeeded / total) * 100.0
        status = "healthy" if failed == 0 else ("degraded" if success_rate >= 70.0 else "critical")

        return {
            "health_status": status,
            "health_score": round(success_rate, 2),
            "total_recent_runs": total,
            "failed_runs": failed,
            "recovered_runs": recovered,
            "unprocessed_dlq_records": dlq_count,
            "active_checkpoints": checkpoints_count,
        }

    def recover_failed_run(self, run_id: str) -> dict[str, Any]:
        """Resume a failed pipeline run from its last succeeded checkpoint."""
        from datanexus.orchestration.pipelines import get_pipeline_registry

        with get_session() as session:
            run = session.get(PipelineRun, run_id)
            if run is None:
                raise ResourceNotFoundError(f"Pipeline run '{run_id}' not found.")
            if run.status not in {"failed", "partial"}:
                raise RecoveryError(
                    f"Pipeline run '{run_id}' is in status '{run.status}' and does not require recovery."
                )
            tasks = session.scalars(
                select(TaskExecution)
                .where(TaskExecution.run_id == run_id)
                .order_by(TaskExecution.id)
            ).all()
            failed_task_names = [t.task_name for t in tasks if t.status == "failed"]
            succeeded_task_names = {t.task_name for t in tasks if t.status == "success"}
            dlq_isolated = len(
                session.scalars(
                    select(RejectedRecord.id).where(RejectedRecord.run_id == run_id)
                ).all()
            )
            pipeline_name = run.pipeline_name

        if not failed_task_names:
            raise RecoveryError(f"No failed tasks found for run '{run_id}'.")

        failed_task = failed_task_names[0]
        registry = get_pipeline_registry()
        if pipeline_name not in registry:
            raise ResourceNotFoundError(f"Pipeline '{pipeline_name}' is not registered.")

        pipeline_def = registry[pipeline_name]
        ckpt_key = f"pipeline:{pipeline_name}:{failed_task}"

        # Re-execute pipeline skipping already-succeeded upstream tasks (idempotent checkpoint resume)
        resumed_result = pipeline_def.runner.execute(
            pipeline_name=pipeline_name,
            tasks=pipeline_def.tasks,
            trigger_type="recovery",
            skip_tasks=succeeded_task_names,
            recovered_from_run_id=run_id,
        )

        recovery_status = "recovered" if resumed_result["status"] == "success" else "failed"
        with get_session() as session:
            orig_run = session.get(PipelineRun, run_id)
            if orig_run and recovery_status == "recovered":
                orig_run.status = "recovered"
                orig_run.finished_at = datetime.now(timezone.utc)
            session.add(
                RecoveryLog(
                    run_id=run_id,
                    failed_task=failed_task,
                    strategy="checkpoint_resume_idempotent_skip",
                    attempt=1,
                    checkpoint_restored=ckpt_key,
                    isolated_records=dlq_isolated,
                    status=recovery_status,
                    details={
                        "recovery_run_id": resumed_result["run_id"],
                        "skipped_upstream_tasks": sorted(succeeded_task_names),
                    },
                )
            )
            session.add(
                AuditLog(
                    actor="recovery_engine",
                    action="recover_pipeline_run",
                    resource=run_id,
                    status=recovery_status,
                    details={"recovery_run_id": resumed_result["run_id"], "failed_task": failed_task},
                )
            )

        logger.info(
            "pipeline_recovery_complete",
            original_run_id=run_id,
            recovery_run_id=resumed_result["run_id"],
            status=recovery_status,
        )
        return {
            "original_run_id": run_id,
            "recovery_run_id": resumed_result["run_id"],
            "pipeline_name": pipeline_name,
            "failed_task": failed_task,
            "skipped_upstream_tasks": sorted(succeeded_task_names),
            "isolated_records": dlq_isolated,
            "status": recovery_status,
        }
