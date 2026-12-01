"""Lakehouse Explorer endpoints for Bronze, Silver, and Gold assets."""

from typing import Any

import pandas as pd
from fastapi import APIRouter

from datanexus.core.exceptions import ValidationError
from datanexus.storage.lakehouse import LakehouseStorage, LayerType

router = APIRouter(prefix="/lakehouse", tags=["lakehouse"])


@router.get("/assets")
async def list_lakehouse_assets(layer: str | None = None) -> list[dict[str, Any]]:
    return LakehouseStorage().list_assets(layer=layer)


@router.get("/assets/{layer}/{dataset_name}/preview")
async def preview_lakehouse_asset(
    layer: LayerType, dataset_name: str, limit: int = 50
) -> dict[str, Any]:
    if layer not in {"bronze", "silver", "gold"}:
        raise ValidationError(f"Invalid lakehouse layer '{layer}'.")
    storage = LakehouseStorage()
    df = storage.read_dataset(layer, dataset_name, limit=min(limit, 200))
    partitions = storage.list_partitions(layer, dataset_name)
    records = df.where(pd.notna(df), None).to_dict(orient="records")
    return {
        "layer": layer,
        "dataset_name": dataset_name,
        "row_count_preview": len(records),
        "columns": [str(c) for c in df.columns],
        "dtypes": {str(c): str(dt) for c, dt in df.dtypes.items()},
        "partitions": partitions[:100],
        "records": records,
    }
