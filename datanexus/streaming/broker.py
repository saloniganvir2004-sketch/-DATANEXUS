"""Durable append-only local topic log and DLQ router (Kafka-compatible interface)."""

import json
import threading
from pathlib import Path
from typing import Any

from datanexus.core.config import get_settings
from datanexus.core.security import validate_identifier

_LOCK = threading.Lock()


class LocalEventBroker:
    """Append-only durable local event log with offset tracking per topic."""

    def __init__(self, base_dir: Path | None = None) -> None:
        settings = get_settings()
        self.base_dir = (
            base_dir or (settings.lakehouse_path / "stream_queue")
        ).resolve()
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def _topic_file(self, topic: str) -> Path:
        safe_topic = validate_identifier(topic.replace(".", "_"), label="topic")
        return self.base_dir / f"{safe_topic}.jsonl"

    def publish(self, topic: str, events: list[dict[str, Any]]) -> dict[str, int]:
        """Append events to topic log with monotonically increasing offsets."""
        path = self._topic_file(topic)
        with _LOCK:
            start_offset = 0
            if path.exists():
                with path.open("r", encoding="utf-8") as f:
                    start_offset = sum(1 for _ in f)

            with path.open("a", encoding="utf-8") as f:
                for idx, payload in enumerate(events):
                    envelope = {"offset": start_offset + idx, "payload": payload}
                    f.write(json.dumps(envelope, default=str) + "\n")

        return {
            "topic": topic,
            "start_offset": start_offset,
            "end_offset": start_offset + len(events),
            "published_count": len(events),
        }

    def read_from_offset(
        self, topic: str, *, offset: int = 0, max_events: int = 1000
    ) -> list[dict[str, Any]]:
        """Read up to max_events starting from a specific integer offset."""
        path = self._topic_file(topic)
        if not path.exists():
            return []

        records: list[dict[str, Any]] = []
        with _LOCK, path.open("r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                item = json.loads(line)
                if int(item["offset"]) >= offset:
                    records.append(item)
                    if len(records) >= max_events:
                        break
        return records

    def topic_stats(self, topic: str) -> dict[str, Any]:
        """Return total messages and file size for a local topic."""
        path = self._topic_file(topic)
        if not path.exists():
            return {"topic": topic, "total_events": 0, "size_bytes": 0}
        with path.open("r", encoding="utf-8") as f:
            count = sum(1 for line in f if line.strip())
        return {
            "topic": topic,
            "total_events": count,
            "size_bytes": path.stat().st_size,
        }
