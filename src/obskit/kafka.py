from datetime import datetime
from typing import Any

from confluent_kafka import Consumer, KafkaException, TopicPartition

MAX_DRAIN = 10_000


def read_committed(bootstrap: str) -> Consumer:
    return _consumer(bootstrap, "read_committed")


def read_uncommitted(bootstrap: str) -> Consumer:
    return _consumer(bootstrap, "read_uncommitted")


def _consumer(bootstrap: str, isolation: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "obskit",
            "enable.auto.commit": False,
            "isolation.level": isolation,
        }
    )


def _data_record(consumer: Any, timeout_s: float) -> Any | None:
    message = consumer.poll(timeout_s)
    if message is not None and message.error() is not None:
        raise KafkaException(message.error())
    return message


def serve_lag_s(
    consumer: Any, topic: str, next_offset: int, now: datetime, timeout_s: float
) -> float:
    consumer.assign([TopicPartition(topic, 0, next_offset)])
    message = _data_record(consumer, timeout_s)
    if message is None:
        return 0.0
    return float(now.timestamp() - message.timestamp()[1] / 1000)


def _end_offset(consumer: Any, topic: str) -> int:
    _, high = consumer.get_watermark_offsets(
        TopicPartition(topic, 0), timeout=5.0, cached=False
    )
    return int(high)


def stuck_records(log_end: Any, stable: Any, topic: str) -> int:
    stable_end = _end_offset(stable, topic)
    return _end_offset(log_end, topic) - stable_end


def count_new(consumer: Any, timeout_s: float) -> int:
    for count in range(MAX_DRAIN):
        if _data_record(consumer, timeout_s) is None:
            return count
    return MAX_DRAIN
