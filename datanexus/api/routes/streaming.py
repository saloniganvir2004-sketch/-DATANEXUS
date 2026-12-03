"""Streaming Intelligence endpoints: produce/consume telemetry batches, offsets, and DLQ."""

from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel, Field
from sqlalchemy import desc, select

from datanexus.core.config import get_settings
from datanexus.db.engine import get_session
from datanexus.db.models import CheckpointState, StreamEventMetric
from datanexus.streaming.broker import LocalEventBroker
from datanexus.streaming.consumer import StreamConsumer
from datanexus.streaming.producer import StreamProducer

router = APIRouter(prefix="/streaming", tags=["streaming"])


class ProduceEventsRequest(BaseModel):
    count: int = Field(default=150, ge=1, le=5000)
    inject_corrupt_ratio: float = Field(default=0.05, ge=0.0, le=0.5)


class ConsumeEventsRequest(BaseModel):
    max_events: int = Field(default=1000, ge=1, le=5000)


@router.get("/status")
async def get_streaming_status() -> dict[str, Any]:
    settings = get_settings()
    broker = LocalEventBroker()
    topic_stats = broker.topic_stats(settings.kafka_topic_events)
    dlq_stats = broker.topic_stats(settings.kafka_topic_dlq)
    ckpt_key = f"stream:datanexus_stream_cg:{settings.kafka_topic_events}"

    with get_session() as session:
        ckpt = session.get(CheckpointState, ckpt_key)
        metrics = session.scalars(
            select(StreamEventMetric)
            .order_by(desc(StreamEventMetric.created_at))
            .limit(40)
        ).all()

    consumer_offset = int(ckpt.last_offset) if ckpt else 0
    lag = max(0, topic_stats["total_events"] - consumer_offset)
    return {
        "mode": settings.datanexus_stream_mode,
        "topic": settings.kafka_topic_events,
        "dlq_topic": settings.kafka_topic_dlq,
        "topic_total_events": topic_stats["total_events"],
        "topic_size_bytes": topic_stats["size_bytes"],
        "consumer_offset": consumer_offset,
        "consumer_lag": lag,
        "dlq_total_events": dlq_stats["total_events"],
        "metrics_history": [
            {
                "id": m.id,
                "topic": m.topic,
                "mode": m.mode,
                "events_produced": m.events_produced,
                "events_consumed": m.events_consumed,
                "events_rejected_dlq": m.events_rejected_dlq,
                "throughput_eps": m.throughput_eps,
                "avg_latency_ms": m.avg_latency_ms,
                "last_offset": m.last_offset,
                "created_at": m.created_at.isoformat() if m.created_at else None,
            }
            for m in metrics
        ],
    }


@router.post("/produce")
async def produce_stream_events(req: ProduceEventsRequest) -> dict[str, Any]:
    return StreamProducer().produce_batch(
        count=req.count, inject_corrupt_ratio=req.inject_corrupt_ratio
    )


@router.post("/consume")
async def consume_stream_events(req: ConsumeEventsRequest) -> dict[str, Any]:
    return StreamConsumer().consume_microbatch(max_events=req.max_events)
