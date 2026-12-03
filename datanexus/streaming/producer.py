"""Event stream producer generating realistic telemetry & order events."""

import random
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from datanexus.core.config import get_settings
from datanexus.core.logging import get_logger
from datanexus.db.engine import get_session
from datanexus.db.models import StreamEventMetric
from datanexus.streaming.broker import LocalEventBroker

logger = get_logger("streaming.producer")

EVENT_TYPES = (
    "page_view",
    "add_to_cart",
    "checkout_started",
    "order_completed",
    "payment_failed",
)
REGIONS = ("apac-jp", "apac-sg", "us-east", "eu-central")


class StreamProducer:
    """Produces structured telemetry events into the local stream broker."""

    def __init__(self, broker: LocalEventBroker | None = None) -> None:
        self.settings = get_settings()
        self.broker = broker or LocalEventBroker()

    def produce_batch(
        self,
        *,
        count: int = 100,
        topic: str | None = None,
        inject_corrupt_ratio: float = 0.05,
        seed: int | None = None,
    ) -> dict[str, Any]:
        target_topic = topic or self.settings.kafka_topic_events
        rng = random.Random(seed)
        t0 = time.perf_counter()
        now = datetime.now(UTC)
        events: list[dict[str, Any]] = []

        for i in range(count):
            event_time = now - timedelta(seconds=rng.randint(0, 120))
            is_corrupt = (
                inject_corrupt_ratio > 0 and rng.random() < inject_corrupt_ratio
            )
            event = {
                "event_id": f"evt_{uuid.uuid4().hex[:12]}",
                "customer_id": None
                if is_corrupt
                else f"CUST-{rng.randint(1001, 1200)}",
                "event_type": "invalid_event"
                if is_corrupt
                else rng.choice(EVENT_TYPES),
                "region": rng.choice(REGIONS),
                "amount": -25.0 if is_corrupt else round(rng.uniform(12.0, 950.0), 2),
                "latency_ms": round(rng.uniform(4.0, 85.0), 2),
                "event_timestamp": event_time.isoformat(),
                "produced_at": now.isoformat(),
                "seq": i,
            }
            events.append(event)

        pub = self.broker.publish(target_topic, events)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        eps = round(count / max(elapsed_ms / 1000.0, 0.001), 2)

        with get_session() as session:
            session.add(
                StreamEventMetric(
                    topic=target_topic,
                    mode=self.settings.datanexus_stream_mode,
                    events_produced=count,
                    events_consumed=0,
                    events_rejected_dlq=0,
                    throughput_eps=eps,
                    avg_latency_ms=elapsed_ms / max(count, 1),
                    last_offset=pub["end_offset"],
                )
            )

        logger.info("stream_batch_produced", topic=target_topic, count=count, eps=eps)
        return {
            **pub,
            "mode": self.settings.datanexus_stream_mode,
            "duration_ms": elapsed_ms,
            "throughput_eps": eps,
        }
