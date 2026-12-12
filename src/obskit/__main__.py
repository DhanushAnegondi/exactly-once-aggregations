import argparse
import logging
import math
import os
import signal
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
import psycopg
from confluent_kafka import OFFSET_END, KafkaException, TopicPartition

from obskit import flink, kafka
from obskit.alert import Obs, PgStore, webhook_notifier
from obskit.checks import RollingCount, freshness_s
from streamagg.trade import PRODUCT_PARTITION

log = logging.getLogger("obskit")

PROBE_TIMEOUT_S = 2.0
LATE_DRAIN_TIMEOUT_S = 0.5
LATE_WINDOW_S = 600.0
HTTP_TIMEOUT_S = 5.0
RECORDED = (
    "ingest_gap",
    "ingest_heartbeat_age_s",
    "serve_version_conflict",
    "dq_violations",
)
# name -> (seconds after which the latest row is stale, value that stands in; None skips it)
STALE_AFTER: dict[str, tuple[float, float | None]] = {
    "ingest_gap": (30.0, None),
    "ingest_heartbeat_age_s": (30.0, math.inf),
    "serve_version_conflict": (600.0, 0.0),
}


@dataclass(frozen=True, slots=True)
class Recorded:
    name: str
    labels: Mapping[str, str]
    observed_at: datetime
    value: float


@dataclass(frozen=True, slots=True)
class Watch:
    obs: Obs
    clock: Callable[[], datetime]
    flink: httpx.Client
    probe: Any
    log_end: Any
    late: Any
    products: tuple[str, ...]
    next_offset: Callable[[], int]
    window_ends: Callable[[], Mapping[str, datetime]]
    late_counts: RollingCount
    recorded: Callable[[], list[Recorded]]


def tick(watch: Watch) -> None:
    now = watch.clock()
    _flink(watch, now)
    _kafka(watch, now)
    ends = watch.window_ends()
    for product in watch.products:
        watch.obs.observe(
            "freshness_s", freshness_s(now, ends.get(product)), {"product_id": product}
        )
    _recorded(watch.obs, watch.recorded(), now)
    watch.obs.prune()


def _recorded(obs: Obs, rows: list[Recorded], now: datetime) -> None:
    for r in rows:
        value = r.value
        if (
            r.name in STALE_AFTER
            and (now - r.observed_at).total_seconds() > STALE_AFTER[r.name][0]
        ):
            stand_in = STALE_AFTER[r.name][1]
            if stand_in is None:
                continue
            value = stand_in
        obs.alert(r.name, value, r.labels)


def _flink(watch: Watch, now: datetime) -> None:
    obs = watch.obs
    try:
        status = flink.job_status(watch.flink)
        running = status is not None and status.state == "RUNNING"
        obs.observe("job_not_running", 0.0 if running else 1.0)
        if status is None or not running:
            return
        stats = flink.checkpoint_stats(watch.flink, status.jid, now)
        lag = flink.watermark_lag_s(watch.flink, status.jid, now)
        dropped = flink.late_dropped(watch.flink, status.jid)
    except httpx.HTTPError as e:
        log.error("flink_unreachable error=%s", type(e).__name__)
        obs.observe("job_not_running", 1.0)
        return
    readings = {
        "checkpoint_duration_p99_ms": stats.duration_p99_ms,
        "checkpoint_size_bytes": stats.size_bytes,
        "checkpoint_alignment_bytes": stats.alignment_bytes,
        "checkpoint_failures_5m": float(stats.failed_5m),
        "watermark_lag_s": lag,
        "late_dropped": dropped,
    }
    for name, value in readings.items():
        if value is not None:
            obs.observe(name, value)


def _kafka(watch: Watch, now: datetime) -> None:
    try:
        lag = kafka.serve_lag_s(
            watch.probe, "agg_1m", watch.next_offset(), now, PROBE_TIMEOUT_S
        )
        stuck = kafka.stuck_records(watch.log_end, watch.probe, "agg_1m")
        watch.late_counts.add(now, kafka.count_new(watch.late, LATE_DRAIN_TIMEOUT_S))
    except KafkaException as e:
        log.error("kafka_probe_failed error=%s", e.args[0])
        return
    watch.obs.observe("serve_lag_s", lag)
    watch.obs.observe("stuck_records", float(stuck))
    watch.obs.observe("late_trades_10m", float(watch.late_counts.total(now)))


def _next_offset(conn: psycopg.Connection) -> int:
    row = conn.execute(
        "select next_offset from ops.consumer_offset where topic = %s and partition = %s",
        ("agg_1m", 0),
    ).fetchone()
    assert row is not None, "ops.consumer_offset has no agg_1m row"
    return int(row[0])


def _window_ends(conn: psycopg.Connection) -> dict[str, datetime]:
    rows = conn.execute(
        "select product_id, max(window_start) + interval '1 minute' from serve.agg_1m group by product_id"
    ).fetchall()
    return {product: end for product, end in rows}


def _recorded_rows(conn: psycopg.Connection) -> list[Recorded]:
    rows = conn.execute(
        "select distinct on (name, labels) name, labels, observed_at, value from ops.metric"
        " where name = any(%s) order by name, labels, observed_at desc",
        (list(RECORDED),),
    ).fetchall()
    return [Recorded(*row) for row in rows]


def _now() -> datetime:
    return datetime.now(UTC)


def main() -> None:
    parser = argparse.ArgumentParser(prog="obskit")
    parser.add_argument("command", choices=["watch"])
    parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    env = os.environ
    bootstrap = env.get("KAFKA_BOOTSTRAP", "localhost:9092")
    interval_s = float(env.get("OBS_INTERVAL_S", "10"))
    products = tuple(env.get("PRODUCTS", ",".join(PRODUCT_PARTITION)).split(","))
    late = kafka.read_committed(bootstrap)
    late.assign([TopicPartition("trades_late", 0, OFFSET_END)])
    with (
        psycopg.connect(
            env.get("PG_DSN", "postgresql://streamagg@localhost:5432/streamagg"),
            autocommit=True,
        ) as conn,
        httpx.Client(
            base_url=env.get("FLINK_REST_URL", "http://localhost:8081"),
            timeout=HTTP_TIMEOUT_S,
        ) as flink_client,
        httpx.Client(timeout=HTTP_TIMEOUT_S) as hook_client,
    ):
        webhook = env.get("OBS_WEBHOOK_URL", "")
        notify = webhook_notifier(webhook, hook_client) if webhook else None
        probe = kafka.read_committed(bootstrap)
        watch = Watch(
            obs=Obs(PgStore(conn), _now, notify),
            clock=_now,
            flink=flink_client,
            probe=probe,
            log_end=kafka.read_uncommitted(bootstrap),
            late=late,
            products=products,
            next_offset=lambda: _next_offset(conn),
            window_ends=lambda: _window_ends(conn),
            recorded=lambda: _recorded_rows(conn),
            late_counts=RollingCount(LATE_WINDOW_S),
        )
        stop = threading.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())
        while not stop.is_set():
            tick(watch)
            stop.wait(interval_s)
        for consumer in (late, probe, watch.log_end):
            consumer.close()


if __name__ == "__main__":
    main()
