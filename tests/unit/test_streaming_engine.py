"""Unit tests for local streaming producer, consumer, event-time windowing, and DLQ."""

from datanexus.streaming.consumer import StreamConsumer
from datanexus.streaming.producer import StreamProducer


def test_streaming_produce_consume_and_dlq() -> None:
    producer = StreamProducer()
    consumer = StreamConsumer()

    pub = producer.produce_batch(count=60, inject_corrupt_ratio=0.1, seed=42)
    assert pub["published_count"] == 60

    cons = consumer.consume_microbatch(max_events=200)
    assert cons["events_read"] == 60
    assert cons["events_valid"] + cons["events_dlq"] == 60
    assert cons["events_dlq"] > 0
    assert cons["checkpoint_offset"] == 60

    # Second consume with no new messages should read 0 events idempotently
    cons2 = consumer.consume_microbatch(max_events=200)
    assert cons2["events_read"] == 0
