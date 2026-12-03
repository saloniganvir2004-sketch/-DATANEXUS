"""Health, system resources, and Command Center observability endpoints."""

import os
from typing import Any

import psutil
from fastapi import APIRouter
from sqlalchemy import desc, func, select

from datanexus import __platform_edition__, __version__
from datanexus.core.config import get_settings
from datanexus.db.engine import check_db_health, get_session
from datanexus.db.models import (
    AuditLog,
    DataQualityReport,
    LakehouseAsset,
    PipelineDefinition,
    PipelineRun,
    RejectedRecord,
)
from datanexus.recovery.engine import RecoveryEngine
from datanexus.storage.minio_adapter import MinIOAdapter

router = APIRouter(tags=["health-observability"])


@router.get("/health")
async def get_health() -> dict[str, Any]:
    settings = get_settings()
    db_status = check_db_health()
    vm = psutil.virtual_memory()
    proc = psutil.Process(os.getpid())
    recovery_health = RecoveryEngine().assess_platform_health()

    return {
        "status": "ok" if db_status.get("connected") else "degraded",
        "version": __version__,
        "edition": __platform_edition__,
        "database": db_status,
        "spark": {
            "master": settings.datanexus_spark_master,
            "driver_memory": settings.datanexus_spark_driver_memory,
            "java_home_configured": os.path.exists(settings.java_home),
        },
        "streaming": {
            "mode": settings.datanexus_stream_mode,
            "v2_kafka_roadmap": "External Kafka cluster available via Docker Compose v2 profile",
        },
        "minio": MinIOAdapter().status(),
        "resources": {
            "cpu_percent": psutil.cpu_percent(interval=0.05),
            "cpu_cores": os.cpu_count(),
            "system_memory_used_pct": vm.percent,
            "api_process_rss_mb": round(proc.memory_info().rss / (1024 * 1024), 2),
        },
        "platform_health": recovery_health,
        "roadmap": {
            "v1_implemented": [
                "Multi-source CSV/JSON/Postgres/REST ingestion",
                "Batch & incremental watermark ETL with SHA-256 deduplication",
                "PySpark Silver & Gold transformations",
                "DuckDB SQL & partition pruning",
                "PostgreSQL + Parquet Bronze/Silver/Gold lakehouse",
                "Data Quality scoring & DLQ quarantine",
                "Local durable event streaming & checkpointing",
                "Deterministic checkpoint recovery & lineage tracking",
            ],
            "v2_planned": [
                "Distributed Apache Kafka cluster",
                "Apache Airflow container scheduler",
                "dbt Core automated warehouse runs",
                "MinIO distributed S3 object storage",
            ],
            "v3_planned": [
                "ML-based anomaly detection",
                "Predictive pipeline health & automated optimization",
            ],
        },
    }


@router.get("/observability/overview")
async def get_observability_overview() -> dict[str, Any]:
    recovery_health = RecoveryEngine().assess_platform_health()
    with get_session() as session:
        all_runs = session.scalars(
            select(PipelineRun).order_by(desc(PipelineRun.started_at))
        ).all()
        pipelines = session.scalars(select(PipelineDefinition)).all()
        assets = session.scalars(select(LakehouseAsset)).all()
        dq_reports = session.scalars(
            select(DataQualityReport)
            .order_by(desc(DataQualityReport.created_at))
            .limit(50)
        ).all()
        audits = session.scalars(
            select(AuditLog).order_by(desc(AuditLog.created_at)).limit(20)
        ).all()
        unprocessed_dlq = int(
            session.scalar(
                select(func.count(RejectedRecord.id)).where(
                    RejectedRecord.reprocessed.is_(False)
                )
            )
            or 0
        )

    total_runs = len(all_runs)
    succeeded = sum(1 for r in all_runs if r.status in {"success", "recovered"})
    failed = sum(1 for r in all_runs if r.status in {"failed", "partial"})
    total_records_out = sum(r.records_out for r in all_runs)
    total_rejected_across_runs = sum(r.records_rejected for r in all_runs)
    durations = [
        r.duration_ms
        for r in all_runs
        if r.duration_ms is not None and r.duration_ms > 0
    ]
    avg_duration_ms = round(sum(durations) / len(durations), 2) if durations else 0.0
    throughputs = [
        r.records_out / (r.duration_ms / 1000.0)
        for r in all_runs
        if r.duration_ms and r.duration_ms > 0 and r.records_out > 0
    ]
    avg_throughput_rps = (
        round(sum(throughputs) / len(throughputs), 2) if throughputs else 0.0
    )
    dq_scores = [q.quality_score for q in dq_reports]
    avg_dq_score = round(sum(dq_scores) / len(dq_scores), 2) if dq_scores else 100.0

    return {
        "kpis": {
            "total_pipeline_runs": total_runs,
            "success_rate_pct": round((succeeded / total_runs) * 100.0, 2)
            if total_runs
            else 100.0,
            "latest_pipeline_health_pct": recovery_health["health_score"],
            "failed_runs": failed,
            "unresolved_failed_runs": recovery_health["unresolved_failed_runs"],
            "historical_failed_runs": recovery_health["historical_failed_runs"],
            "active_pipelines": sum(1 for p in pipelines if p.is_active),
            "records_processed": total_records_out,
            "records_rejected": unprocessed_dlq,
            "total_rejected_across_runs": total_rejected_across_runs,
            "unprocessed_dlq_records": unprocessed_dlq,
            "avg_quality_score": avg_dq_score,
            "avg_duration_ms": avg_duration_ms,
            "avg_throughput_rps": avg_throughput_rps,
            "lakehouse_assets_count": len(assets),
            "lakehouse_total_rows": sum(a.row_count for a in assets),
            "lakehouse_total_bytes": sum(a.size_bytes for a in assets),
        },
        "recent_runs": [
            {
                "run_id": r.run_id,
                "pipeline_name": r.pipeline_name,
                "trigger_type": r.trigger_type,
                "status": r.status,
                "started_at": r.started_at.isoformat() if r.started_at else None,
                "duration_ms": r.duration_ms,
                "records_in": r.records_in,
                "records_out": r.records_out,
                "records_rejected": r.records_rejected,
                "quality_score": r.quality_score,
                "error_message": r.error_message,
            }
            for r in all_runs[:20]
        ],
        "recent_audits": [
            {
                "actor": a.actor,
                "action": a.action,
                "resource": a.resource,
                "status": a.status,
                "created_at": a.created_at.isoformat() if a.created_at else None,
            }
            for a in audits
        ],
    }
