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

        assets = client.get("/api/v1/lakehouse/assets")
        assert assets.status_code == 200
        asset_ids = {a["asset_id"] for a in assets.json()}
        assert "bronze.orders" in asset_ids
        assert "silver.orders_clean" in asset_ids
        assert "gold.customer_revenue_mart" in asset_ids

        preview = client.get("/api/v1/lakehouse/assets/gold/customer_revenue_mart/preview?limit=10")
        assert preview.status_code == 200
        assert preview.json()["row_count_preview"] == 10

        lineage = client.get("/api/v1/lineage/graph")
        assert lineage.status_code == 200
        assert len(lineage.json()["edges"]) >= 5

        dq = client.get("/api/v1/quality/reports")
        assert dq.status_code == 200
        assert len(dq.json()) >= 1
