"""Stream source connector wrapping the local durable event broker."""

import pandas as pd

from datanexus.sources.base import DataSourceConnector, SourceReadResult
from datanexus.streaming.broker import LocalEventBroker


class StreamSourceConnector(DataSourceConnector):
    """Reads buffered stream messages as a micro-batch DataFrame."""

    source_type = "stream"

    def __init__(self, topic: str, broker: LocalEventBroker | None = None) -> None:
        self.topic = topic
        self.broker = broker or LocalEventBroker()

    def read(
        self,
        *,
        watermark_column: str | None = None,
        since_watermark: str | None = None,
        limit: int | None = None,
    ) -> SourceReadResult:
        since_offset = int(since_watermark) if since_watermark and since_watermark.isdigit() else 0
        messages = self.broker.read_from_offset(
            self.topic, offset=since_offset, max_events=limit or 1000
        )
        rows = [
            {**msg["payload"], "_stream_offset": msg["offset"]}
            for msg in messages
        ]
        df = pd.DataFrame(rows)
        next_offset = str(messages[-1]["offset"] + 1) if messages else str(since_offset)
        return SourceReadResult(
            dataframe=df,
            source_name=f"stream:{self.topic}",
            source_type=self.source_type,
            watermark_column="_stream_offset",
            watermark_value=next_offset,
            metadata={"topic": self.topic, "count": len(rows)},
        )
