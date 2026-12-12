from datetime import UTC, datetime

import pytest
from confluent_kafka import KafkaError, KafkaException
from obskit_fakes import FakeConsumer, FakeMessage

from obskit.kafka import count_new, serve_lag_s, stuck_records

NOW = datetime(2026, 12, 12, 12, 0, 10, tzinfo=UTC)
TS_MS = int(datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC).timestamp() * 1000)


def test_serve_lag_is_now_minus_the_first_data_record_from_next_offset() -> None:
    consumer = FakeConsumer([FakeMessage(TS_MS)])
    assert serve_lag_s(consumer, "agg_1m", 42, NOW, timeout_s=2.0) == 10.0
    assert consumer.assigned == [("agg_1m", 0, 42)]
    assert consumer.timeouts == [2.0]


def test_serve_lag_is_zero_when_nothing_arrives_before_the_end() -> None:
    assert serve_lag_s(FakeConsumer([None]), "agg_1m", 0, NOW, timeout_s=2.0) == 0.0


def test_serve_lag_raises_the_broker_error() -> None:
    error = KafkaError(KafkaError._TRANSPORT)
    with pytest.raises(KafkaException):
        serve_lag_s(
            FakeConsumer([FakeMessage(error=error)]), "agg_1m", 0, NOW, timeout_s=2.0
        )


def test_stuck_records_is_log_end_minus_last_stable_offset() -> None:
    log_end = FakeConsumer([], marks=(0, 12))
    stable = FakeConsumer([], marks=(0, 10))
    assert stuck_records(log_end, stable, "agg_1m") == 2


def test_count_new_counts_data_records_until_the_end() -> None:
    consumer = FakeConsumer(
        [FakeMessage(1), FakeMessage(2), FakeMessage(3), None, FakeMessage(4)]
    )
    assert count_new(consumer, timeout_s=0.5) == 3
