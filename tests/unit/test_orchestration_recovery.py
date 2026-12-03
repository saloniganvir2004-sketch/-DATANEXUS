"""Unit tests for DAG topological sort, fault injection, checkpoint recovery, and lineage."""

import pytest

from datanexus.core.exceptions import OrchestrationError
from datanexus.lineage.tracker import LineageTracker
from datanexus.orchestration.dag import DAGTask, topological_sort
from datanexus.orchestration.pipelines import (
    run_registered_pipeline,
    sync_pipeline_definitions,
)
from datanexus.recovery.engine import RecoveryEngine
from scripts.generate_sample_data import generate_all_samples


def test_topological_sort_rejects_cycles() -> None:
    t1 = DAGTask(name="a", fn=lambda _c: {}, depends_on=["b"])
    t2 = DAGTask(name="b", fn=lambda _c: {}, depends_on=["a"])
    with pytest.raises(OrchestrationError):
        topological_sort([t1, t2])


def test_dag_runner_retries_and_checkpoint_recovery() -> None:
    generate_all_samples(seed=42)
    sync_pipeline_definitions()

    failed = run_registered_pipeline(
        "ecommerce_lakehouse_etl",
        trigger_type="fault_injection",
        inject_failure_task="spark_gold_marts",
    )
    assert failed["status"] == "failed"

    recovery = RecoveryEngine().recover_failed_run(failed["run_id"])
    assert recovery["status"] == "recovered"
    assert recovery["failed_task"] == "spark_gold_marts"
    assert "spark_silver_orders" in recovery["skipped_upstream_tasks"]

    lineage = LineageTracker().get_lineage_graph()
    assert len(lineage["edges"]) > 0
    impact = LineageTracker().trace_impact("bronze.orders")
    assert "silver.orders_clean" in impact["downstream"]
