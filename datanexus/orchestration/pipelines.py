"""Registered production pipelines for DATANEXUS Version 1.0."""

from dataclasses import dataclass
from typing import Any

from datanexus.core.config import get_settings
from datanexus.core.exceptions import ResourceNotFoundError
from datanexus.db.engine import get_session
from datanexus.db.models import PipelineDefinition
from datanexus.ingestion.engine import IngestionEngine
from datanexus.orchestration.dag import DAGRunner, DAGTask
from datanexus.processing.spark_etl import SparkETLProcessor
from datanexus.processing.sql_engine import SQLProcessingEngine
from datanexus.quality.engine import DataQualityEngine
from datanexus.quality.rules import QualityRuleSpec
from datanexus.sources.csv_source import CSVSourceConnector
from datanexus.sources.json_source import JSONSourceConnector
from datanexus.storage.lakehouse import LakehouseStorage
from datanexus.streaming.consumer import StreamConsumer
from datanexus.streaming.producer import StreamProducer


@dataclass
class RegisteredPipeline:
    name: str
    display_name: str
    description: str
    schedule_cron: str
    version_tag: str
    tasks: list[DAGTask]
    runner: DAGRunner


def _task_ingest_customers(ctx: dict[str, Any]) -> dict[str, Any]:
    samples = get_settings().raw_samples_path
    return IngestionEngine().ingest(
        CSVSourceConnector(samples / "customers.csv"),
        dataset_name="customers",
        mode="batch",
        dedup_keys=["customer_id"],
        run_id=ctx["run_id"],
    )


def _task_ingest_products(ctx: dict[str, Any]) -> dict[str, Any]:
    samples = get_settings().raw_samples_path
    return IngestionEngine().ingest(
        JSONSourceConnector(samples / "products.json"),
        dataset_name="products",
        mode="batch",
        dedup_keys=["product_id"],
        run_id=ctx["run_id"],
    )


def _task_ingest_orders(ctx: dict[str, Any]) -> dict[str, Any]:
    samples = get_settings().raw_samples_path
    return IngestionEngine().ingest(
        CSVSourceConnector(samples / "orders_batch.csv"),
        dataset_name="orders",
        mode="batch",
        watermark_column="order_timestamp",
        dedup_keys=["order_id"],
        run_id=ctx["run_id"],
    )


def _task_validate_orders_bronze(ctx: dict[str, Any]) -> dict[str, Any]:
    storage = LakehouseStorage()
    df = storage.read_dataset("bronze", "orders")
    rules = [
        QualityRuleSpec(
            name="orders_required_columns",
            rule_type="required_columns",
            columns=[
                "order_id",
                "customer_id",
                "product_id",
                "quantity",
                "unit_price",
                "status",
            ],
        ),
        QualityRuleSpec(
            name="order_id_not_null", rule_type="not_null", column="order_id"
        ),
        QualityRuleSpec(
            name="customer_id_not_null", rule_type="not_null", column="customer_id"
        ),
        QualityRuleSpec(name="order_id_unique", rule_type="unique", column="order_id"),
        QualityRuleSpec(
            name="quantity_positive",
            rule_type="numeric_range",
            column="quantity",
            min_value=1,
            max_value=500,
        ),
        QualityRuleSpec(
            name="unit_price_non_negative",
            rule_type="numeric_range",
            column="unit_price",
            min_value=0.01,
            max_value=50000,
        ),
        QualityRuleSpec(
            name="valid_order_status",
            rule_type="allowed_values",
            column="status",
            allowed_values=["completed", "shipped", "pending", "cancelled"],
        ),
        QualityRuleSpec(
            name="customer_fk_integrity",
            rule_type="referential_integrity",
            column="customer_id",
            reference_layer="bronze",
            reference_dataset="customers",
            reference_column="customer_id",
        ),
    ]
    # Normalize status preview only for Bronze enum rule check, leaving raw values for Silver Spark cleaning
    df_for_check = df.copy()
    if "status" in df_for_check.columns:
        df_for_check["status"] = (
            df_for_check["status"].astype(str).str.strip().str.lower()
        )
    res = DataQualityEngine(storage).validate(
        df_for_check,
        dataset_name="orders",
        layer="bronze",
        rules=rules,
        run_id=ctx["run_id"],
    )
    # Write validated clean bronze subset for downstream Silver processing if any rows rejected
    if res["rejected_records"] > 0 and len(res["passed_df"]) > 0:
        storage.write_dataset(
            res["passed_df"],
            layer="bronze",
            dataset_name="orders",
            storage_format="parquet",
            sync_postgres=True,
            mode="overwrite",
        )
    return {
        "report_id": res["report_id"],
        "quality_score": res["quality_score"],
        "rejected_records": res["rejected_records"],
        "records_out": res["passed_records"],
    }


def _task_spark_silver_orders(ctx: dict[str, Any]) -> dict[str, Any]:
    return SparkETLProcessor().transform_orders_bronze_to_silver(
        bronze_dataset="orders",
        silver_dataset="orders_clean",
        partition_by="order_date",
        run_id=ctx["run_id"],
    )


def _task_spark_gold_marts(ctx: dict[str, Any]) -> dict[str, Any]:
    return SparkETLProcessor().build_gold_analytics(
        orders_silver="orders_clean",
        customers_bronze="customers",
        products_bronze="products",
        run_id=ctx["run_id"],
    )


def _task_incremental_orders_ingest(ctx: dict[str, Any]) -> dict[str, Any]:
    samples = get_settings().raw_samples_path
    return IngestionEngine().ingest(
        JSONSourceConnector(samples / "orders_incremental_v2.json"),
        dataset_name="orders",
        mode="incremental",
        watermark_column="order_timestamp",
        dedup_keys=["order_id"],
        allow_schema_evolution=True,
        run_id=ctx["run_id"],
    )


def _task_produce_stream(ctx: dict[str, Any]) -> dict[str, Any]:
    count = int(ctx["params"].get("event_count", 150))
    return StreamProducer().produce_batch(count=count, inject_corrupt_ratio=0.05)


def _task_consume_stream(ctx: dict[str, Any]) -> dict[str, Any]:
    return StreamConsumer().consume_microbatch(max_events=2000)


def _task_audit_lakehouse_quality(ctx: dict[str, Any]) -> dict[str, Any]:
    storage = LakehouseStorage()
    dq = DataQualityEngine(storage)
    scores: list[float] = []
    rejected_total = 0

    for layer, ds, rules in [
        (
            "bronze",
            "customers",
            [
                QualityRuleSpec(
                    name="customer_id_not_null",
                    rule_type="not_null",
                    column="customer_id",
                ),
                QualityRuleSpec(
                    name="customer_id_unique", rule_type="unique", column="customer_id"
                ),
            ],
        ),
        (
            "silver",
            "orders_clean",
            [
                QualityRuleSpec(
                    name="silver_order_not_null",
                    rule_type="not_null",
                    column="order_id",
                ),
                QualityRuleSpec(
                    name="silver_total_amount_pos",
                    rule_type="numeric_range",
                    column="total_amount",
                    min_value=0.01,
                ),
            ],
        ),
    ]:
        try:
            df = storage.read_dataset(layer, ds)  # type: ignore[arg-type]
            res = dq.validate(
                df, dataset_name=ds, layer=layer, rules=rules, run_id=ctx["run_id"]
            )
            scores.append(res["quality_score"])
            rejected_total += res["rejected_records"]
        except ResourceNotFoundError:
            continue

    sql_summary = SQLProcessingEngine(storage).run_sql_aggregation_comparison(
        dataset_name="orders_clean", layer="silver"
    )
    avg_score = round(sum(scores) / len(scores), 2) if scores else 100.0
    return {
        "quality_score": avg_score,
        "rejected_records": rejected_total,
        "records_out": sql_summary["rows_scanned"],
    }


def get_pipeline_registry() -> dict[str, RegisteredPipeline]:
    runner = DAGRunner()
    return {
        "ecommerce_lakehouse_etl": RegisteredPipeline(
            name="ecommerce_lakehouse_etl",
            display_name="E-Commerce Lakehouse Full ETL (Bronze -> Silver -> Gold)",
            description=(
                "Multi-source CSV/JSON ingestion into Bronze, Data Quality validation & DLQ quarantine, "
                "PySpark cleaning/deduplication/partitioning into Silver, and PySpark analytical joins into Gold."
            ),
            schedule_cron="0 */6 * * *",
            version_tag="v1.0",
            runner=runner,
            tasks=[
                DAGTask(name="ingest_customers", fn=_task_ingest_customers),
                DAGTask(name="ingest_products", fn=_task_ingest_products),
                DAGTask(name="ingest_orders", fn=_task_ingest_orders),
                DAGTask(
                    name="validate_orders_bronze",
                    fn=_task_validate_orders_bronze,
                    depends_on=["ingest_customers", "ingest_orders"],
                ),
                DAGTask(
                    name="spark_silver_orders",
                    fn=_task_spark_silver_orders,
                    depends_on=["validate_orders_bronze"],
                ),
                DAGTask(
                    name="spark_gold_marts",
                    fn=_task_spark_gold_marts,
                    depends_on=["spark_silver_orders", "ingest_products"],
                ),
            ],
        ),
        "incremental_orders_sync": RegisteredPipeline(
            name="incremental_orders_sync",
            display_name="Incremental Orders Sync & Schema Evolution",
            description=(
                "Watermark-based incremental JSON ingestion with schema evolution tracking, "
                "SHA-256 deduplication, Silver PySpark refresh, and Gold mart recomputation."
            ),
            schedule_cron="*/30 * * * *",
            version_tag="v1.0",
            runner=runner,
            tasks=[
                DAGTask(
                    name="incremental_orders_ingest", fn=_task_incremental_orders_ingest
                ),
                DAGTask(
                    name="validate_orders_incremental",
                    fn=_task_validate_orders_bronze,
                    depends_on=["incremental_orders_ingest"],
                ),
                DAGTask(
                    name="spark_silver_refresh",
                    fn=_task_spark_silver_orders,
                    depends_on=["validate_orders_incremental"],
                ),
                DAGTask(
                    name="spark_gold_refresh",
                    fn=_task_spark_gold_marts,
                    depends_on=["spark_silver_refresh"],
                ),
            ],
        ),
        "streaming_microbatch_etl": RegisteredPipeline(
            name="streaming_microbatch_etl",
            display_name="Streaming Telemetry Micro-Batch Pipeline",
            description=(
                "Produces telemetry events into the durable local stream broker and consumes "
                "micro-batches with event-time windowing, offset checkpoints, and DLQ routing."
            ),
            schedule_cron="*/5 * * * *",
            version_tag="v1.0 (Local Stream)",
            runner=runner,
            tasks=[
                DAGTask(name="produce_telemetry_events", fn=_task_produce_stream),
                DAGTask(
                    name="consume_telemetry_microbatch",
                    fn=_task_consume_stream,
                    depends_on=["produce_telemetry_events"],
                ),
            ],
        ),
        "lakehouse_quality_audit": RegisteredPipeline(
            name="lakehouse_quality_audit",
            display_name="Lakehouse Quality & DuckDB SQL Audit",
            description=(
                "Evaluates data quality rules across Bronze and Silver lakehouse assets and "
                "runs DuckDB SQL aggregation checks."
            ),
            schedule_cron="0 * * * *",
            version_tag="v1.0",
            runner=runner,
            tasks=[
                DAGTask(name="audit_quality_and_sql", fn=_task_audit_lakehouse_quality),
            ],
        ),
    }


def sync_pipeline_definitions() -> None:
    """Persist registered pipeline definitions to PostgreSQL."""
    registry = get_pipeline_registry()
    with get_session() as session:
        for pipe in registry.values():
            dag_spec = {
                "tasks": [
                    {
                        "name": t.name,
                        "depends_on": t.depends_on,
                        "max_retries": t.max_retries,
                    }
                    for t in pipe.tasks
                ]
            }
            retry_policy = {"max_retries": 2, "strategy": "exponential_backoff"}
            existing = session.get(PipelineDefinition, pipe.name)
            if existing is None:
                session.add(
                    PipelineDefinition(
                        name=pipe.name,
                        display_name=pipe.display_name,
                        description=pipe.description,
                        version_tag=pipe.version_tag,
                        schedule_cron=pipe.schedule_cron,
                        dag_spec=dag_spec,
                        retry_policy=retry_policy,
                        is_active=True,
                    )
                )
            else:
                existing.display_name = pipe.display_name
                existing.description = pipe.description
                existing.version_tag = pipe.version_tag
                existing.schedule_cron = pipe.schedule_cron
                existing.dag_spec = dag_spec


def run_registered_pipeline(
    pipeline_name: str,
    *,
    trigger_type: str = "manual",
    params: dict[str, Any] | None = None,
    inject_failure_task: str | None = None,
) -> dict[str, Any]:
    """Execute a registered pipeline by name."""
    registry = get_pipeline_registry()
    if pipeline_name not in registry:
        raise ResourceNotFoundError(f"Pipeline '{pipeline_name}' does not exist.")
    pipe = registry[pipeline_name]
    return pipe.runner.execute(
        pipeline_name=pipe.name,
        tasks=pipe.tasks,
        trigger_type=trigger_type,
        params=params,
        inject_failure_task=inject_failure_task,
    )
