"""Processing Laboratory endpoints: PySpark ETL, DuckDB SQL comparisons, and partition pruning."""

from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

from datanexus.processing.spark_etl import SparkETLProcessor
from datanexus.processing.sql_engine import SQLProcessingEngine

router = APIRouter(prefix="/processing", tags=["processing"])


class PartitionPruningRequest(BaseModel):
    dataset_name: str = "orders_clean"
    layer: str = "silver"
    target_partition_value: str | None = None


@router.post("/spark-etl")
async def run_spark_etl() -> dict[str, Any]:
    processor = SparkETLProcessor()
    silver_res = processor.transform_orders_bronze_to_silver()
    gold_res = processor.build_gold_analytics()
    return {"silver": silver_res, "gold": gold_res}


@router.post("/sql-comparison")
async def run_sql_comparison(
    dataset_name: str = "orders_clean", layer: str = "silver"
) -> dict[str, Any]:
    return SQLProcessingEngine().run_sql_aggregation_comparison(
        dataset_name=dataset_name, layer=layer
    )


@router.post("/partition-pruning")
async def run_partition_pruning(req: PartitionPruningRequest) -> dict[str, Any]:
    return SQLProcessingEngine().run_partition_pruning_experiment(
        dataset_name=req.dataset_name,
        layer=req.layer,
        target_partition_value=req.target_partition_value,
    )
