"""Stream consumer with event-time windowing, validation, checkpointing, and DLQ routing."""

import time
from datetime import UTC, datetime
from typing import Any

import pandas as pd

from datanexus.core.config import get_settings
from datanexus.core.logging import get_logger
from datanexus.db.engine import get_session
from datanexus.db.models import CheckpointState, LineageEdge, StreamEventMetric
from datanexus.storage.lakehouse import LakehouseStorage
from datanexus.streaming.broker import LocalEventBroker

logger = get_logger("streaming.consumer")
VALID_EVENT_TYPES = {
    "page_view",
    "add_to_cart",
    "checkout_started",
    "order_completed",
    "payment_failed",
}


class StreamConsumer:
    """Consumes micro-batches from the event broker with offset checkpoints and DLQ."""

    def __init__(
        self,
        broker: LocalEventBroker | None = None,
        storage: LakehouseStorage | None = None,
    ) -> None:
        self.settings = get_settings()
        self.broker = broker or LocalEventBroker()
        self.storage = storage or LakehouseStorage()

    def consume_microbatch(
        self,
        *,
        topic: str | None = None,
        dlq_topic: str | None = None,
        consumer_group: str = "datanexus_stream_cg",
        max_events: int = 1000,
        persist_lakehouse: bool = True,
    ) -> dict[str, Any]:
        target_topic = topic or self.settings.kafka_topic_events
        target_dlq = dlq_topic or self.settings.kafka_topic_dlq
        ckpt_key = f"stream:{consumer_group}:{target_topic}"

        last_offset = 0
        with get_session() as session:
            ckpt = session.get(CheckpointState, ckpt_key)
            if ckpt:
                last_offset = int(ckpt.last_offset)

        t0 = time.perf_counter()
        messages = self.broker.read_from_offset(
            target_topic, offset=last_offset, max_events=max_events
        )
        if not messages:
            return {
                "topic": target_topic,
                "mode": self.settings.datanexus_stream_mode,
                "events_read": 0,
                "events_valid": 0,
                "events_dlq": 0,
                "checkpoint_offset": last_offset,
                "duration_ms": 0.0,
                "throughput_eps": 0.0,
            }

        valid_records: list[dict[str, Any]] = []
        dlq_records: list[dict[str, Any]] = []
        latencies: list[float] = []
        now = datetime.now(UTC)

        for msg in messages:
            offset = int(msg["offset"])
            payload = dict(msg["payload"])
            payload["_stream_offset"] = offset
            errors: list[str] = []

            if not payload.get("customer_id"):
                errors.append("missing customer_id")
            if payload.get("event_type") not in VALID_EVENT_TYPES:
                errors.append(f"invalid event_type: {payload.get('event_type')}")
            try:
                amt = float(payload.get("amount", -1))
                if amt < 0:
                    errors.append("negative amount")
            except (TypeError, ValueError):
                errors.append("non-numeric amount")

            # Event-time bucket (minute granularity)
            try:
                evt_dt = datetime.fromisoformat(str(payload.get("event_timestamp")))
                if evt_dt.tzinfo is None:
                    evt_dt = evt_dt.replace(tzinfo=UTC)
                payload["event_window_minute"] = evt_dt.strftime("%Y-%m-%d %H:%M")
                latencies.append(max(0.0, (now - evt_dt).total_seconds() * 1000.0))
            except (ValueError, TypeError, OverflowError):
                errors.append("invalid event_timestamp")

            if errors:
                dlq_records.append(
                    {"offset": offset, "errors": errors, "payload": payload}
                )
            else:
                valid_records.append(payload)

        if dlq_records:
            self.broker.publish(target_dlq, dlq_records)

        if valid_records and persist_lakehouse:
            valid_df = pd.DataFrame(valid_records)
            self.storage.write_dataset(
                valid_df,
                layer="bronze",
                dataset_name="telemetry_stream",
                storage_format="parquet",
                sync_postgres=True,
                mode="append",
            )
            agg_df = valid_df.groupby(
                ["event_window_minute", "region", "event_type"], as_index=False
            ).agg(
                event_count=("event_id", "count"),
                total_amount=("amount", "sum"),
                avg_latency_ms=("latency_ms", "mean"),
            )
            agg_df["total_amount"] = agg_df["total_amount"].round(2)
            agg_df["avg_latency_ms"] = agg_df["avg_latency_ms"].round(2)
            self.storage.write_dataset(
                agg_df,
                layer="silver",
                dataset_name="telemetry_windowed",
                storage_format="parquet",
                sync_postgres=True,
                mode="overwrite",
            )

        new_offset = int(messages[-1]["offset"]) + 1
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        eps = round(len(messages) / max(elapsed_ms / 1000.0, 0.001), 2)
        avg_lat = round(sum(latencies) / len(latencies), 2) if latencies else 0.0

        with get_session() as session:
            ckpt = session.get(CheckpointState, ckpt_key)
            if ckpt is None:
                session.add(
                    CheckpointState(
                        checkpoint_key=ckpt_key,
                        component="streaming",
                        dataset_name="telemetry_stream",
                        last_offset=new_offset,
                        state_json={
                            "topic": target_topic,
                            "consumer_group": consumer_group,
                        },
                    )
                )
            else:
                ckpt.last_offset = new_offset

            session.add(
                StreamEventMetric(
                    topic=target_topic,
                    mode=self.settings.datanexus_stream_mode,
                    events_produced=0,
                    events_consumed=len(valid_records),
                    events_rejected_dlq=len(dlq_records),
                    throughput_eps=eps,
                    avg_latency_ms=avg_lat,
                    last_offset=new_offset,
                )
            )
            if valid_records:
                session.add(
                    LineageEdge(
                        source_asset=f"stream.{target_topic}",
                        source_layer="source",
                        target_asset="bronze.telemetry_stream",
                        target_layer="bronze",
                        transformation_name="stream_microbatch_ingest",
                        transformation_type=self.settings.datanexus_stream_mode,
                        column_mapping={"event_id": "event_id", "amount": "amount"},
                    )
                )
                session.add(
                    LineageEdge(
                        source_asset="bronze.telemetry_stream",
                        source_layer="bronze",
                        target_asset="silver.telemetry_windowed",
                        target_layer="silver",
                        transformation_name="event_time_window_aggregation",
                        transformation_type="streaming_window",
                        column_mapping={
                            "event_timestamp": "event_window_minute",
                            "amount": "total_amount",
                        },
                    )
                )

        logger.info(
            "stream_microbatch_consumed",
            topic=target_topic,
            read=len(messages),
            valid=len(valid_records),
            dlq=len(dlq_records),
            new_offset=new_offset,
        )
        return {
            "topic": target_topic,
            "dlq_topic": target_dlq,
            "mode": self.settings.datanexus_stream_mode,
            "events_read": len(messages),
            "events_valid": len(valid_records),
            "events_dlq": len(dlq_records),
            "checkpoint_offset": new_offset,
            "duration_ms": elapsed_ms,
            "throughput_eps": eps,
            "avg_event_lag_ms": avg_lat,
        }
