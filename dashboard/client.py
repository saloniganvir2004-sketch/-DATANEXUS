"""Typed REST API client for the DATANEXUS Streamlit dashboard."""

import os
from typing import Any

import httpx


def get_api_base_url() -> str:
    return os.environ.get("DATANEXUS_API_BASE_URL", "http://127.0.0.1:8000").rstrip("/")


class DataNexusClient:
    """Thin synchronous HTTPX wrapper communicating with the DATANEXUS FastAPI backend."""

    def __init__(self, base_url: str | None = None, timeout: float = 120.0) -> None:
        self.base_url = (base_url or get_api_base_url()).rstrip("/")
        self.timeout = timeout

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        url = f"{self.base_url}{path}"
        with httpx.Client(timeout=self.timeout) as client:
            resp = client.request(method, url, **kwargs)
            if resp.status_code >= 400:
                try:
                    err = resp.json().get("error", {})
                    msg = err.get("message") or resp.text
                except ValueError:
                    msg = resp.text
                raise RuntimeError(f"API {resp.status_code}: {msg}")
            return resp.json()

    def get_health(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/health")

    def get_overview(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/observability/overview")

    def list_pipelines(self) -> list[dict[str, Any]]:
        return self._request("GET", "/api/v1/pipelines")

    def run_pipeline(
        self,
        pipeline_name: str,
        *,
        trigger_type: str = "manual",
        inject_failure_task: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/v1/pipelines/{pipeline_name}/run",
            json={
                "trigger_type": trigger_type,
                "inject_failure_task": inject_failure_task,
                "params": params or {},
            },
        )

    def backfill_pipeline(
        self, pipeline_name: str, partitions: list[str]
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/v1/pipelines/{pipeline_name}/backfill",
            json={"partitions": partitions},
        )

    def list_runs(self, limit: int = 40) -> list[dict[str, Any]]:
        return self._request("GET", f"/api/v1/pipelines/runs?limit={limit}")

    def get_run_details(self, run_id: str) -> dict[str, Any]:
        return self._request("GET", f"/api/v1/pipelines/runs/{run_id}")

    def list_samples(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/ingestion/samples")

    def upload_dataset(
        self,
        *,
        filename: str,
        file_bytes: bytes,
        dataset_name: str,
        mode: str = "batch",
        watermark_column: str = "",
    ) -> dict[str, Any]:
        files = {"file": (filename, file_bytes)}
        data = {
            "dataset_name": dataset_name,
            "mode": mode,
            "watermark_column": watermark_column,
        }
        return self._request("POST", "/api/v1/ingestion/upload", files=files, data=data)

    def run_ingestion(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/api/v1/ingestion/run", json=payload)

    def list_batches(self, limit: int = 40) -> list[dict[str, Any]]:
        return self._request("GET", f"/api/v1/ingestion/batches?limit={limit}")

    def list_lakehouse_assets(self, layer: str | None = None) -> list[dict[str, Any]]:
        q = f"?layer={layer}" if layer else ""
        return self._request("GET", f"/api/v1/lakehouse/assets{q}")

    def preview_lakehouse_asset(
        self, layer: str, dataset_name: str, limit: int = 50
    ) -> dict[str, Any]:
        return self._request(
            "GET",
            f"/api/v1/lakehouse/assets/{layer}/{dataset_name}/preview?limit={limit}",
        )

    def run_spark_etl(self) -> dict[str, Any]:
        return self._request("POST", "/api/v1/processing/spark-etl")

    def run_sql_comparison(
        self, dataset_name: str = "orders_clean", layer: str = "silver"
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/v1/processing/sql-comparison?dataset_name={dataset_name}&layer={layer}",
        )

    def run_partition_pruning(
        self,
        dataset_name: str = "orders_clean",
        layer: str = "silver",
        target_partition_value: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/processing/partition-pruning",
            json={
                "dataset_name": dataset_name,
                "layer": layer,
                "target_partition_value": target_partition_value,
            },
        )

    def get_streaming_status(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/streaming/status")

    def produce_stream_events(
        self, count: int = 150, inject_corrupt_ratio: float = 0.05
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/streaming/produce",
            json={"count": count, "inject_corrupt_ratio": inject_corrupt_ratio},
        )

    def consume_stream_events(self, max_events: int = 1000) -> dict[str, Any]:
        return self._request(
            "POST", "/api/v1/streaming/consume", json={"max_events": max_events}
        )

    def list_quality_reports(self, limit: int = 40) -> list[dict[str, Any]]:
        return self._request("GET", f"/api/v1/quality/reports?limit={limit}")

    def list_rejected_records(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._request("GET", f"/api/v1/quality/rejected?limit={limit}")

    def run_quality_audit(self) -> dict[str, Any]:
        return self._request("POST", "/api/v1/quality/audit")

    def get_dlq_summary(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/quality/dlq/summary")

    def replay_dlq(
        self, dataset_name: str = "orders", limit: int = 5000
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/v1/quality/dlq/replay?dataset_name={dataset_name}&limit={limit}",
        )

    def get_lineage_graph(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/lineage/graph")

    def get_asset_impact(self, asset_id: str) -> dict[str, Any]:
        return self._request("GET", f"/api/v1/lineage/impact/{asset_id}")

    def get_recovery_overview(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/recovery/overview")

    def recover_run(self, run_id: str) -> dict[str, Any]:
        return self._request("POST", f"/api/v1/recovery/recover/{run_id}")

    def get_benchmark_results(self, limit: int = 100) -> dict[str, Any]:
        return self._request("GET", f"/api/v1/benchmarks/results?limit={limit}")

    def run_benchmarks(self, include_large: bool = False) -> dict[str, Any]:
        return self._request(
            "POST", "/api/v1/benchmarks/run", json={"include_large": include_large}
        )
