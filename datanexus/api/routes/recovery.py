"""Recovery Center endpoints: failed runs, checkpoints, recovery triggers, and logs."""

from typing import Any

from fastapi import APIRouter

from datanexus.recovery.engine import RecoveryEngine

router = APIRouter(prefix="/recovery", tags=["recovery"])


@router.get("/overview")
async def get_recovery_overview() -> dict[str, Any]:
    engine = RecoveryEngine()
    return {
        "health": engine.assess_platform_health(),
        "failed_runs": engine.get_failed_runs(),
        "checkpoints": engine.get_checkpoints(),
        "recovery_logs": engine.get_recovery_logs(),
    }


@router.post("/recover/{run_id}")
async def recover_run(run_id: str) -> dict[str, Any]:
    return RecoveryEngine().recover_failed_run(run_id)
