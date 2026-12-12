from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from confluent_kafka import KafkaError

T0 = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    def __init__(self, start: datetime = T0) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class FakeStore:
    def __init__(self) -> None:
        self.metrics: list[tuple[str, dict[str, str], datetime, float]] = []
        self.alerts: list[Any] = []
        self.pruned: list[datetime] = []
        self.seeded: dict[tuple[str, tuple[tuple[str, str], ...]], tuple[str, str]] = {}

    def add_metric(
        self, name: str, labels: Mapping[str, str], observed_at: datetime, value: float
    ) -> None:
        self.metrics.append((name, dict(labels), observed_at, value))

    def add_alert(self, row: Any) -> None:
        self.alerts.append(row)

    def last_alert(
        self, name: str, labels: Mapping[str, str]
    ) -> tuple[str, str] | None:
        return self.seeded.get((name, tuple(sorted(labels.items()))))

    def prune_metrics(self, older_than: datetime) -> int:
        self.pruned.append(older_than)
        return 0


class FakeMessage:
    def __init__(self, ts_ms: int = 0, error: KafkaError | None = None) -> None:
        self._ts, self._error = ts_ms, error

    def timestamp(self) -> tuple[int, int]:
        return (1, self._ts)

    def error(self) -> KafkaError | None:
        return self._error


class FakeConsumer:
    def __init__(
        self, messages: list[FakeMessage | None], marks: tuple[int, int] = (0, 0)
    ) -> None:
        self.messages, self.marks = list(messages), marks
        self.assigned: list[tuple[str, int, int]] = []
        self.timeouts: list[float] = []

    def assign(self, partitions: list) -> None:
        self.assigned = [(p.topic, p.partition, p.offset) for p in partitions]

    def poll(self, timeout: float) -> FakeMessage | None:
        self.timeouts.append(timeout)
        return self.messages.pop(0) if self.messages else None

    def get_watermark_offsets(
        self, partition, timeout: float, cached: bool
    ) -> tuple[int, int]:
        return self.marks
