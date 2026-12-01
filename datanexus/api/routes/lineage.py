"""Lineage Explorer endpoints."""

from typing import Any

from fastapi import APIRouter

from datanexus.lineage.tracker import LineageTracker

router = APIRouter(prefix="/lineage", tags=["lineage"])


@router.get("/graph")
async def get_lineage_graph() -> dict[str, Any]:
    return LineageTracker().get_lineage_graph()


@router.get("/impact/{asset_id:path}")
async def get_asset_impact(asset_id: str) -> dict[str, Any]:
    return LineageTracker().trace_impact(asset_id)
