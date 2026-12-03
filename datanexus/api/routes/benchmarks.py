"""Performance Observatory endpoints for executing and inspecting real benchmarks."""

import json
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel
from sqlalchemy import desc, select

from benchmarks.runner import run_all_benchmarks
from datanexus.core.config import get_settings
from datanexus.db.engine import get_session
from datanexus.db.models import BenchmarkResult

router = APIRouter(prefix="/benchmarks", tags=["benchmarks"])


class BenchmarkRunRequest(BaseModel):
    include_large: bool = False


@router.get("/results")
async def get_benchmark_results(limit: int = 100) -> dict[str, Any]:
    settings = get_settings()
    with get_session() as session:
        rows = session.scalars(
            select(BenchmarkResult)
            .order_by(desc(BenchmarkResult.created_at))
            .limit(min(limit, 200))
        ).all()

    latest_file = settings.benchmark_results_path / "latest_benchmarks.json"
    file_meta: dict[str, Any] = {}
    if latest_file.exists():
        try:
            payload = json.loads(latest_file.read_text(encoding="utf-8"))
            file_meta = {
                "generated_at": payload.get("generated_at"),
                "environment": payload.get("environment", {}),
            }
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            file_meta = {}

    return {
        "metadata": file_meta,
        "results": [
            {
                "id": r.id,
                "experiment_name": r.experiment_name,
                "category": r.category,
                "engine": r.engine,
                "dataset_size": r.dataset_size,
                "duration_ms": r.duration_ms,
                "throughput_rps": r.throughput_rps,
                "memory_mb": r.memory_mb,
                "metrics": r.metrics_json,
                "created_at": r.created_at.isoformat() if r.created_at else None,
            }
            for r in rows
        ],
    }


@router.post("/run")
async def execute_benchmarks(req: BenchmarkRunRequest) -> dict[str, Any]:
    return run_all_benchmarks(include_large=req.include_large)
