"""Integration tests for FastAPI REST endpoints and end-to-end workflows."""

from fastapi.testclient import TestClient

from datanexus.api.app import create_app
from scripts.generate_sample_data import generate_all_samples


def test_fastapi_end_to_end_lifecycle() -> None:
    generate_all_samples(seed=42)
    app = create_app()

    with TestClient(app) as client:
        health = client.get("/api/v1/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"
        assert client.get("/health").status_code == 200

        pipes = client.get("/api/v1/pipelines")
        assert pipes.status_code == 200
        assert len(pipes.json()) == 4

        run_resp = client.post(
            "/api/v1/pipelines/ecommerce_lakehouse_etl/run",
            json={"trigger_type": "integration_test"},
        )
        assert run_resp.status_code == 200
        run_data = run_resp.json()
        assert run_data["status"] == "success"
        assert run_data["records_rejected"] > 0

        inc_resp = client.post(
            "/api/v1/pipelines/incremental_orders_sync/run",
            json={"trigger_type": "integration_test"},
        )
        assert inc_resp.status_code == 200
        assert inc_resp.json()["status"] == "success"

        stream_prod = client.post(
            "/api/v1/streaming/produce", json={"count": 50, "inject_corrupt_ratio": 0.1}
        )
        assert stream_prod.status_code == 200
        stream_cons = client.post("/api/v1/streaming/consume", json={"max_events": 200})
        assert stream_cons.status_code == 200
        assert stream_cons.json()["events_read"] == 50

        sql_cmp = client.post("/api/v1/processing/sql-comparison")
        assert sql_cmp.status_code == 200
        prune_res = client.post("/api/v1/processing/partition-pruning", json={})
        assert prune_res.status_code == 200

        fault_resp = client.post(
            "/api/v1/pipelines/ecommerce_lakehouse_etl/run",
            json={
                "trigger_type": "fault_injection",
                "inject_failure_task": "spark_gold_marts",
            },
        )
        assert fault_resp.status_code == 200
        assert fault_resp.json()["status"] == "failed"

        rec_resp = client.post(
            f"/api/v1/recovery/recover/{fault_resp.json()['run_id']}"
        )
        assert rec_resp.status_code == 200
        assert rec_resp.json()["status"] == "recovered"

        dlq_sum = client.get("/api/v1/quality/dlq/summary")
        assert dlq_sum.status_code == 200
        assert dlq_sum.json()["unprocessed_count"] > 0
        dlq_rep = client.post("/api/v1/quality/dlq/replay")
        assert dlq_rep.status_code == 200

        assets = client.get("/api/v1/lakehouse/assets")
        assert assets.status_code == 200
        asset_ids = {a["asset_id"] for a in assets.json()}
        assert "bronze.orders" in asset_ids
        assert "silver.orders_clean" in asset_ids
        assert "gold.customer_revenue_mart" in asset_ids

        preview = client.get(
            "/api/v1/lakehouse/assets/gold/customer_revenue_mart/preview?limit=10"
        )
        assert preview.status_code == 200
        assert preview.json()["row_count_preview"] == 10

        lineage = client.get("/api/v1/lineage/graph")
        assert lineage.status_code == 200
        assert len(lineage.json()["edges"]) >= 5

        dq = client.get("/api/v1/quality/reports")
        assert dq.status_code == 200
        assert len(dq.json()) >= 1

        overview = client.get("/api/v1/observability/overview")
        assert overview.status_code == 200
        assert overview.json()["kpis"]["unresolved_failed_runs"] == 0
