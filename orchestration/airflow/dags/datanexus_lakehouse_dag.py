"""Apache Airflow 2.x DAG definition for DATANEXUS Lakehouse ETL (Version 2.0 Docker Profile)."""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Allows syntax/import inspection outside Airflow container
    DAG = None
    PythonOperator = None


def _trigger_datanexus_stage(stage: str) -> None:
    import httpx

    with httpx.Client(timeout=60.0) as client:
        if stage == "full_etl":
            resp = client.post(
                "http://datanexus-api:8000/api/v1/pipelines/ecommerce_lakehouse_etl/run",
                json={"trigger_type": "airflow_scheduled"},
            )
            resp.raise_for_status()
        elif stage == "quality_audit":
            resp = client.post("http://datanexus-api:8000/api/v1/quality/audit")
            resp.raise_for_status()


if DAG is not None:
    default_args = {
        "owner": "datanexus-platform",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    }

    with DAG(
        dag_id="datanexus_lakehouse_etl",
        default_args=default_args,
        description="Orchestrates DATANEXUS Bronze -> Silver -> Gold Lakehouse ETL",
        schedule="0 */6 * * *",
        start_date=datetime(2026, 11, 1),
        catchup=False,
        tags=["datanexus", "lakehouse", "v2-airflow"],
    ) as dag:
        run_etl = PythonOperator(
            task_id="trigger_ecommerce_lakehouse_etl",
            python_callable=_trigger_datanexus_stage,
            op_kwargs={"stage": "full_etl"},
        )
        run_dq_audit = PythonOperator(
            task_id="trigger_lakehouse_quality_audit",
            python_callable=_trigger_datanexus_stage,
            op_kwargs={"stage": "quality_audit"},
        )
        run_etl >> run_dq_audit
