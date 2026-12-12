import os
import re
import secrets
import subprocess
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    IsolationLevel,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    OffsetSpec,
    ResourceType,
)

from streamagg.trade import Agg, Trade, parse_agg, serialize_trade, timestamp_ms

ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = "localhost:9092"
REST = "http://localhost:8081"
DAY = "2026-01-01T00:"


def trade(trade_id: int, at: str, price: str, size: str) -> Trade:
    time_ = datetime.fromisoformat(f"{DAY}{at}.000000Z")
    return Trade("ETH-USD", trade_id, Decimal(price), Decimal(size), time_, time_, "replay")


def agg(
    start: str, count: int, volume: str, notional: str, ohlc: tuple[str, str, str, str], ids: tuple[int, int]
) -> Agg:
    window_start = datetime.fromisoformat(f"{DAY}{start}:00Z")
    return Agg("ETH-USD", window_start, count, Decimal(volume), Decimal(notional), *map(Decimal, ohlc), *ids)


T1 = trade(1, "00:10", "100", "1")
T2 = trade(2, "00:20", "102", "2")
T3 = trade(3, "01:03", "101", "1")
T4_IN_LATENESS = trade(4, "00:30", "99", "3")
T5 = trade(5, "12:03", "101", "1")
T6_BEYOND_LATENESS = trade(6, "00:40", "98", "1")

FIRE_00_A = agg("00", 2, "3", "304", ("100", "102", "100", "102"), (1, 2))
FIRE_00_B = agg("00", 3, "6", "601", ("100", "102", "99", "99"), (1, 4))
FIRE_01 = agg("01", 1, "1", "101", ("101", "101", "101", "101"), (3, 3))


def produce(topic: str, trades: list[Trade]) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    for t in trades:
        producer.produce(topic, key=t.product_id, value=serialize_trade(t), timestamp=timestamp_ms(t))
    assert producer.flush(30) == 0


def consume(topic: str, isolation: str, want: int, timeout_s: float) -> list[str]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"test-{secrets.token_hex(4)}",
            "enable.auto.commit": False,
            "isolation.level": isolation,
        }
    )
    consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])
    values: list[str] = []
    deadline = time.monotonic() + timeout_s
    while len(values) < want and (left := deadline - time.monotonic()) > 0:
        msg = consumer.poll(left)
        if msg is None:
            break
        assert msg.error() is None, msg.error()
        values.append(msg.value().decode())
    consumer.close()
    return values


def end_offset(topic: str, isolation: IsolationLevel) -> int:
    partition = TopicPartition(topic, 0)
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    futures = admin.list_offsets({partition: OffsetSpec.latest()}, isolation_level=isolation)
    return futures[partition].result(timeout=30).offset


def compose(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, check=False)


def checkpoint(job_id: str) -> int:
    trigger = httpx.post(f"{REST}/jobs/{job_id}/checkpoints", json={}).raise_for_status().json()["request-id"]
    deadline = time.monotonic() + 60
    while (status := httpx.get(f"{REST}/jobs/{job_id}/checkpoints/{trigger}").json())["status"]["id"] != "COMPLETED":
        assert time.monotonic() < deadline, f"checkpoint not COMPLETED in 60 s: {status}"
        time.sleep(0.5)
    assert "failure-cause" not in status["operation"], status
    return status["operation"]["checkpointId"]


def job_metric(job_id: str, name: str) -> int:
    found = httpx.get(f"{REST}/jobs/{job_id}/metrics", params={"get": name}).json()
    return int(found[0]["value"]) if found else 0


def taskmanager() -> dict:
    [tm] = httpx.get(f"{REST}/taskmanagers").json()["taskmanagers"]
    names = "Status.JVM.Memory.Direct.MemoryUsed,Status.JVM.Memory.Metaspace.Used"
    metrics = httpx.get(f"{REST}/taskmanagers/{tm['id']}/metrics", params={"get": names}).json()
    return {"id": tm["id"]} | {m["id"].split(".")[-2]: int(m["value"]) // 2**20 for m in metrics}


@pytest.fixture
def job(kafka_topics: Callable[..., dict[str, str]]) -> Iterator[tuple[dict[str, str], str]]:
    topics = kafka_topics(["trades", "trades_late", "agg_1m"])
    keep = [ConfigEntry("retention.ms", "-1", incremental_operation=AlterConfigOpType.SET)]
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    altered = admin.incremental_alter_configs(
        [ConfigResource(ResourceType.TOPIC, t, incremental_configs=keep) for t in topics.values()]
    )
    for future in altered.values():
        future.result()
    prefix = topics["trades"].removesuffix("trades")
    run = compose(
        "exec",
        "-T",
        "-e",
        "KAFKA_BOOTSTRAP=kafka:19092",
        "-e",
        "CHECKPOINT_INTERVAL_MS=3600000",
        "jobmanager",
        "flink",
        "run",
        "--detached",
        "-D",
        "execution.checkpointing.dir=file:///flink/test-checkpoints",
        "-D",
        "execution.checkpointing.externalized-checkpoint-retention=DELETE_ON_CANCELLATION",
        "--python",
        "/opt/streamagg/src/streamagg/flink_job.py",
        "--pyFiles",
        "/opt/streamagg/src",
        prefix,
    )
    found = re.search(r"JobID ([0-9a-f]{32})", run.stdout)
    assert found, run.stdout + run.stderr
    yield topics, found.group(1)
    httpx.patch(f"{REST}/jobs/{found.group(1)}", params={"mode": "cancel"}).raise_for_status()


def test_agg_is_invisible_to_read_committed_until_its_checkpoint_completes(job: tuple[dict[str, str], str]) -> None:
    topics, job_id = job
    produce(topics["trades"], [T1, T2, T3])
    assert len(consume(topics["agg_1m"], "read_uncommitted", 1, 120)) == 1
    produce(topics["trades"], [T4_IN_LATENESS])

    uncommitted = consume(topics["agg_1m"], "read_uncommitted", 2, 60)
    stable_end = end_offset(topics["agg_1m"], IsolationLevel.READ_COMMITTED)
    log_end = end_offset(topics["agg_1m"], IsolationLevel.READ_UNCOMMITTED)
    checkpoint(job_id)
    committed_after = consume(topics["agg_1m"], "read_committed", 2, 60)

    assert [parse_agg(v) for v in uncommitted] == [FIRE_00_A, FIRE_00_B]
    assert stable_end < log_end
    assert [parse_agg(v) for v in committed_after] == [FIRE_00_A, FIRE_00_B]


def test_late_trade_refires_inside_lateness_and_goes_to_trades_late_beyond_it(job: tuple[dict[str, str], str]) -> None:
    topics, job_id = job
    produce(topics["trades"], [T1, T2, T3])
    assert len(consume(topics["agg_1m"], "read_uncommitted", 1, 120)) == 1
    produce(topics["trades"], [T4_IN_LATENESS])
    assert len(consume(topics["agg_1m"], "read_uncommitted", 2, 60)) == 2
    produce(topics["trades"], [T5])
    assert len(consume(topics["agg_1m"], "read_uncommitted", 3, 60)) == 3
    produce(topics["trades"], [T6_BEYOND_LATENESS])
    assert len(consume(topics["trades_late"], "read_uncommitted", 1, 60)) == 1

    checkpoint(job_id)
    aggs = [parse_agg(v) for v in consume(topics["agg_1m"], "read_committed", 4, 30)]
    late = consume(topics["trades_late"], "read_committed", 2, 10)

    assert aggs == [FIRE_00_A, FIRE_00_B, FIRE_01]
    assert late == [serialize_trade(T6_BEYOND_LATENESS)]


@pytest.mark.skipif(os.environ.get("STREAMAGG_TM_KILL") != "1", reason="kills the shared taskmanager")
def test_restore_after_taskmanager_kill_commits_each_fire_once(job: tuple[dict[str, str], str]) -> None:
    topics, job_id = job
    produce(topics["trades"], [T1, T2, T3])
    assert len(consume(topics["agg_1m"], "read_uncommitted", 1, 120)) == 1
    before_kill = checkpoint(job_id)
    assert len(consume(topics["agg_1m"], "read_committed", 1, 60)) == 1
    produce(topics["trades"], [T4_IN_LATENESS])
    assert len(consume(topics["agg_1m"], "read_uncommitted", 2, 60)) == 2

    assert compose("kill", "taskmanager").returncode == 0
    assert compose("start", "taskmanager").returncode == 0
    produce(topics["trades"], [T5])
    assert len(consume(topics["agg_1m"], "read_uncommitted", 4, 180)) == 4
    checkpoint(job_id)
    aggs = [parse_agg(v) for v in consume(topics["agg_1m"], "read_committed", 4, 30)]
    restored = httpx.get(f"{REST}/jobs/{job_id}/checkpoints").json()["latest"]["restored"]

    assert aggs == [FIRE_00_A, FIRE_00_B, FIRE_01]
    assert restored and restored["id"] == before_kill


@pytest.mark.skipif(
    os.environ.get("STREAMAGG_FAILOVERS") != "1", reason="25 failovers on the shared taskmanager, about 5 min"
)
def test_taskmanager_survives_25_failovers_on_a_poison_record(job: tuple[dict[str, str], str]) -> None:
    topics, job_id = job
    tm_before = taskmanager()
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    producer.produce(topics["trades"], value=serialize_trade(T1), timestamp=timestamp_ms(T1) + 1)
    assert producer.flush(30) == 0

    seen = 0
    deadline = time.monotonic() + 900
    while seen < 25 and time.monotonic() < deadline:
        if (restarts := job_metric(job_id, "numRestarts")) > seen:
            seen = restarts
            print(f"failover {seen}: taskmanager {taskmanager()}")
        time.sleep(2)
    tm_after = taskmanager()
    causes = httpx.get(f"{REST}/jobs/{job_id}/exceptions").json()["exceptionHistory"]["entries"]

    assert seen >= 25
    assert tm_after["id"] == tm_before["id"]
    assert causes and all("record timestamp" in c["stacktrace"] for c in causes), {c["exceptionName"] for c in causes}
