"""Apache Airflow 2.x DAG for incremental orders watermark sync (Version 2.0 Docker Profile)."""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:
    DAG = None
    PythonOperator = None


def _run_incremental_sync() -> None:
    import httpx

    with httpx.Client(timeout=60.0) as client:
        resp = client.post(
            "http://datanexus-api:8000/api/v1/pipelines/incremental_orders_sync/run",
            json={"trigger_type": "airflow_incremental"},
        )
        resp.raise_for_status()


if DAG is not None:
    with DAG(
        dag_id="datanexus_incremental_orders_sync",
        default_args={
            "owner": "datanexus-platform",
            "retries": 2,
            "retry_delay": timedelta(minutes=1),
        },
        description="Incremental watermark ingestion and Silver/Gold refresh",
        schedule="*/30 * * * *",
        start_date=datetime(2026, 11, 1),
        catchup=False,
        tags=["datanexus", "incremental", "v2-airflow"],
    ) as dag:
        PythonOperator(
            task_id="run_incremental_orders_sync",
            python_callable=_run_incremental_sync,
        )
