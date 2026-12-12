import secrets
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from confluent_kafka import Producer

from dqkit.runner import Result, record
from obskit import kafka
from obskit.__main__ import _next_offset, _recorded, _recorded_rows, _window_ends
from obskit.alert import Obs, PgStore
from streamagg import ingest, serve

BOOTSTRAP = "localhost:9092"
T0 = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(pg_dsn, autocommit=True) as connection:
        connection.execute("truncate ops.metric, ops.alert")
        yield connection


def test_metric_write_is_idempotent_and_prune_keeps_the_last_fourteen_days(
    conn: psycopg.Connection,
) -> None:
    store = PgStore(conn)
    store.add_metric("serve_lag_s", {"topic": "agg_1m"}, T0, 1.5)
    store.add_metric("serve_lag_s", {"topic": "agg_1m"}, T0, 1.5)
    store.add_metric("serve_lag_s", {"topic": "agg_1m"}, T0 - timedelta(days=15), 9.0)
    assert store.prune_metrics(T0 - timedelta(days=14)) == 1
    rows = conn.execute(
        "select name, labels, observed_at, value from ops.metric"
    ).fetchall()
    assert rows == [("serve_lag_s", {"topic": "agg_1m"}, T0, 1.5)]


def test_alert_state_changes_land_in_ops_alert_and_survive_a_restart(
    conn: psycopg.Connection,
) -> None:
    now = [T0]
    obs = Obs(PgStore(conn), lambda: now[0])
    obs.alert("freshness_s", 200.0, {"product_id": "BTC-USD"})
    obs.alert("freshness_s", 210.0, {"product_id": "BTC-USD"})
    restarted = Obs(PgStore(conn), lambda: now[0])
    restarted.alert("freshness_s", 220.0, {"product_id": "BTC-USD"})
    now[0] = T0 + timedelta(seconds=10)
    restarted.alert("freshness_s", 5.0, {"product_id": "BTC-USD"})
    rows = conn.execute(
        "select raised_at, name, labels, state, severity, value, threshold from ops.alert order by alert_id"
    ).fetchall()
    labels = {"product_id": "BTC-USD"}
    assert rows == [
        (T0, "freshness_s", labels, "firing", "warn", 200.0, 180.0),
        (
            T0 + timedelta(seconds=10),
            "freshness_s",
            labels,
            "resolved",
            "warn",
            5.0,
            180.0,
        ),
    ]


def test_infinite_freshness_is_stored_as_a_null_value(conn: psycopg.Connection) -> None:
    Obs(PgStore(conn), lambda: T0).alert(
        "freshness_s", float("inf"), {"product_id": "SOL-USD"}
    )
    assert conn.execute("select state, value from ops.alert").fetchall() == [
        ("firing", None)
    ]


def test_watch_reads_next_offset_and_last_window_end_per_product(
    conn: psycopg.Connection,
) -> None:
    conn.execute("delete from serve.agg_1m")
    assert _next_offset(conn) == 0
    assert _window_ends(conn) == {}
    for minute in (0, 1):
        conn.execute(
            "insert into serve.agg_1m (product_id, window_start, trade_count, volume, notional, open_price,"
            " high_price, low_price, close_price, first_trade_id, last_trade_id, source)"
            " values (%s, %s, 1, 1, 1, 1, 1, 1, 1, 5, 5, 'stream')",
            ("BTC-USD", T0 + timedelta(minutes=minute)),
        )
    assert _window_ends(conn) == {"BTC-USD": T0 + timedelta(minutes=2)}


def test_probes_against_real_kafka_transactions(
    kafka_topics: Callable[..., dict[str, str]],
) -> None:
    topic = kafka_topics(["agg_1m"])["agg_1m"]
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "transactional.id": f"obskit-test-{secrets.token_hex(4)}",
        }
    )
    producer.init_transactions()
    ts_ms = int(datetime.now(UTC).timestamp() * 1000)
    produced_at = datetime.fromtimestamp(ts_ms / 1000, UTC)

    producer.begin_transaction()
    producer.produce(topic, b"{}", key=b"BTC-USD", timestamp=ts_ms)
    producer.commit_transaction()
    producer.begin_transaction()
    producer.produce(topic, b"{}", key=b"BTC-USD", timestamp=ts_ms)
    producer.flush()

    probe, log_end = kafka.read_committed(BOOTSTRAP), kafka.read_uncommitted(BOOTSTRAP)
    try:
        thirty_s_later = produced_at + timedelta(seconds=30)
        assert kafka.serve_lag_s(probe, topic, 0, thirty_s_later, timeout_s=5.0) == 30.0
        assert kafka.serve_lag_s(probe, topic, 2, thirty_s_later, timeout_s=2.0) == 0.0
        assert kafka.stuck_records(log_end, probe, topic) == 1
        producer.commit_transaction()
        deadline = time.monotonic() + 10
        while (stuck := kafka.stuck_records(log_end, probe, topic)) > 0 and time.monotonic() < deadline:
            time.sleep(0.2)
        assert stuck == 0
    finally:
        probe.close()
        log_end.close()


def test_watch_turns_ingest_gap_serve_conflict_and_dq_violation_into_ops_alert_rows(
    conn: psycopg.Connection, pg_dsn: str
) -> None:
    ingest.handle(
        {"type": "heartbeat", "product_id": "BTC-USD", "last_trade_id": 105},
        {"BTC-USD": 100},
        [],
        lambda *_: [],
        datetime.now(UTC),
        report=ingest._reporter(pg_dsn),
    )
    conn.execute(serve.CONFLICT_METRIC, (2.0,))
    record(conn, [Result("agg_gap", 1, [])], datetime.now(UTC))
    now = datetime.now(UTC)
    clock = [now]
    obs = Obs(PgStore(conn), lambda: clock[0])
    for at in (now, now + timedelta(seconds=10)):
        clock[0] = at
        _recorded(obs, _recorded_rows(conn), at)
    fired = conn.execute(
        "select name, labels, state, severity from ops.alert order by name"
    ).fetchall()
    assert fired == [
        ("dq_violations", {"check": "agg_gap"}, "firing", "page"),
        ("ingest_gap", {"product_id": "BTC-USD"}, "firing", "page"),
        ("serve_version_conflict", {}, "firing", "page"),
    ]
