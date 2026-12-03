"""End-to-end automated demonstration script for DATANEXUS Version 1.0."""

import json

from datanexus.db.migrations import run_migrations
from datanexus.lineage.tracker import LineageTracker
from datanexus.orchestration.pipelines import (
    run_registered_pipeline,
    sync_pipeline_definitions,
)
from datanexus.processing.sql_engine import SQLProcessingEngine
from datanexus.recovery.engine import RecoveryEngine
from datanexus.storage.lakehouse import LakehouseStorage


def main() -> None:
    print("=== DATANEXUS Version 1.0 End-to-End Verification ===")
    run_migrations()
    sync_pipeline_definitions()

    full_etl = run_registered_pipeline("ecommerce_lakehouse_etl")
    print(
        "[1] Full Lakehouse ETL:",
        json.dumps(
            {
                k: full_etl[k]
                for k in (
                    "run_id",
                    "status",
                    "duration_ms",
                    "records_out",
                    "records_rejected",
                    "quality_score",
                )
            }
        ),
    )

    inc_sync = run_registered_pipeline("incremental_orders_sync")
    print(
        "[2] Incremental Orders Sync:",
        json.dumps(
            {k: inc_sync[k] for k in ("run_id", "status", "duration_ms", "records_out")}
        ),
    )

    stream_res = run_registered_pipeline(
        "streaming_microbatch_etl", params={"event_count": 200}
    )
    print(
        "[3] Streaming Microbatch:",
        json.dumps(
            {
                k: stream_res[k]
                for k in ("run_id", "status", "records_out", "records_rejected")
            }
        ),
    )

    pruning = SQLProcessingEngine().run_partition_pruning_experiment()
    print("[4] Partition Pruning Lab:", json.dumps(pruning))

    fault_run = run_registered_pipeline(
        "ecommerce_lakehouse_etl",
        trigger_type="fault_injection",
        inject_failure_task="spark_gold_marts",
    )
    recovery_res = RecoveryEngine().recover_failed_run(fault_run["run_id"])
    print("[5] Fault Injection & Recovery:", json.dumps(recovery_res))

    assets = LakehouseStorage().list_assets()
    lineage = LineageTracker().get_lineage_graph()
    print(
        f"[6] Lakehouse Assets: {len(assets)} | Lineage Nodes: {len(lineage['nodes'])} | Edges: {len(lineage['edges'])}"
    )


if __name__ == "__main__":
    main()
