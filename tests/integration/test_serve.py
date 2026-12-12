import secrets
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg
import pytest
from confluent_kafka import Producer

from streamagg import serve
from streamagg.trade import Agg, TradeError, serialize_agg

BOOTSTRAP = "localhost:9092"
T0 = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
POLL = 2.0
INSERT_STORED = (
    "insert into serve.agg_1m (product_id, window_start, trade_count, volume, notional,"
    " open_price, high_price, low_price, close_price, first_trade_id, last_trade_id, source)"
    " values ('BTC-USD', %s, %s, %s, %s, 100, 100, 100, 100, 1, %s, 'stream')"
)


def agg(product="BTC-USD", minute=0, count=1, volume="1"):
    return Agg(
        product_id=product,
        window_start=T0 + timedelta(minutes=minute),
        trade_count=count,
        volume=Decimal(volume),
        notional=Decimal(volume) * 100,
        open_price=Decimal(100),
        high_price=Decimal(100),
        low_price=Decimal(100),
        close_price=Decimal(100),
        first_trade_id=1,
        last_trade_id=count,
    )


def produce(topic, *transactions, raw=()):
    producer = Producer(
        {"bootstrap.servers": BOOTSTRAP, "transactional.id": f"test-{secrets.token_hex(4)}"}
    )
    producer.init_transactions()
    for commit, aggs in transactions:
        producer.begin_transaction()
        for a in aggs:
            producer.produce(topic, key=a.product_id, value=serialize_agg(a), partition=0)
        for value in raw:
            producer.produce(topic, value=value, partition=0)
        producer.flush()
        if commit:
            producer.commit_transaction()
        else:
            producer.abort_transaction()


def served(dsn):
    with psycopg.connect(dsn) as conn:
        found = conn.execute(
            "select product_id, window_start, trade_count, volume from serve.agg_1m"
        ).fetchall()
    return {(p, w): (c, v) for p, w, c, v in found}


def next_offset(dsn, topic):
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            "select next_offset from ops.consumer_offset where topic = %s and partition = 0",
            (topic,),
        ).fetchone()[0]


def conflicts(dsn):
    with psycopg.connect(dsn) as conn:
        return conn.execute(
            "select value from ops.metric where name = 'serve_version_conflict'"
        ).fetchall()


def key(a):
    return (a.product_id, a.window_start)


def run(dsn, topic, **kwargs):
    return serve.run(dsn, BOOTSTRAP, topic, poll_timeout_s=POLL, stop_at_end=True, **kwargs)


@pytest.fixture
def env(pg_dsn, kafka_topics):
    topic = kafka_topics(["agg_1m"])["agg_1m"]
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("truncate serve.agg_1m")
        conn.execute("delete from ops.metric")
        conn.execute(
            "insert into ops.consumer_offset (topic, partition, next_offset) values (%s, 0, 0)",
            (topic,),
        )
    return pg_dsn, topic


def test_committed_records_land_aborted_ones_do_not(env):
    dsn, topic = env
    btc_early, btc_final, eth = agg(count=2, volume="2"), agg(count=3, volume="3"), agg("ETH-USD")
    aborted, sol = agg("BTC-USD", minute=1, count=9), agg("SOL-USD", count=4, volume="4")
    produce(topic, (True, [btc_early, btc_final, eth]), (False, [aborted]), (True, [sol]))
    assert run(dsn, topic) == "drained"
    assert served(dsn) == {
        key(btc_final): (3, Decimal(3)),
        key(eth): (1, Decimal(1)),
        key(sol): (4, Decimal(4)),
    }
    assert next_offset(dsn, topic) == 7


def test_older_fire_does_not_move_a_stored_row_back(env):
    dsn, topic = env
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INSERT_STORED, (T0, 5, 5, 500, 5))
    produce(topic, (True, [agg(count=3, volume="3")]))
    run(dsn, topic)
    assert served(dsn) == {("BTC-USD", T0): (5, Decimal(5))}
    assert next_offset(dsn, topic) == 1
    assert conflicts(dsn) == []


def test_equal_count_different_payload_counts_one_summed_metric_row(env):
    dsn, topic = env
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INSERT_STORED, (T0, 3, 3, 300, 3))
    twin = agg(count=3, volume="7")
    eth_first, eth_second = agg("ETH-USD", count=2, volume="2"), agg("ETH-USD", count=2, volume="8")
    produce(topic, (True, [twin, eth_first, eth_second]))
    run(dsn, topic)
    assert conflicts(dsn) == [(2.0,)]
    assert served(dsn) == {
        ("BTC-USD", T0): (3, Decimal(3)),
        ("ETH-USD", T0): (2, Decimal(2)),
    }


def test_failure_between_upsert_and_offset_leaves_nothing_and_restart_resumes(env, monkeypatch):
    dsn, topic = env
    batch = [agg(minute=m, count=m + 1, volume=str(m + 1)) for m in range(4)]
    produce(topic, (True, batch))
    real = serve.advance_offset
    calls = []

    def crash_on_second(*args):
        calls.append(args)
        if len(calls) == 2:
            raise RuntimeError("killed after the upsert")
        real(*args)

    monkeypatch.setattr(serve, "advance_offset", crash_on_second)
    with pytest.raises(RuntimeError, match="killed"):
        run(dsn, topic, batch_size=2)
    assert set(served(dsn)) == {key(batch[0]), key(batch[1])}
    assert next_offset(dsn, topic) == 2

    monkeypatch.setattr(serve, "advance_offset", real)
    assert run(dsn, topic, batch_size=2) == "drained"
    assert served(dsn) == {key(a): (a.trade_count, a.volume) for a in batch}
    assert next_offset(dsn, topic) == 4


def test_second_serve_exits_skipped_and_writes_nothing(env):
    dsn, topic = env
    produce(topic, (True, [agg()]))
    with psycopg.connect(dsn, autocommit=True) as holder:
        holder.execute("select pg_advisory_lock(hashtext('streamagg-serve'))")
        assert run(dsn, topic) == "skipped"
    assert served(dsn) == {}
    assert next_offset(dsn, topic) == 0


def test_zero_row_offset_update_rolls_back_the_upsert_and_raises(env, monkeypatch):
    dsn, topic = env
    produce(topic, (True, [agg()]))
    real = serve.write_aggs

    def write_then_move_offset(conn, aggs):
        real(conn, aggs)
        with psycopg.connect(dsn, autocommit=True) as other:
            other.execute(
                "update ops.consumer_offset set next_offset = 99 where topic = %s", (topic,)
            )

    monkeypatch.setattr(serve, "write_aggs", write_then_move_offset)
    with pytest.raises(serve.Fenced):
        run(dsn, topic)
    assert served(dsn) == {}
    assert next_offset(dsn, topic) == 99


def test_undecodable_record_stops_the_partition_and_writes_nothing(env):
    dsn, topic = env
    produce(topic, (True, [agg()]), raw=[b"not json"])
    with pytest.raises(TradeError, match="offset 1"):
        run(dsn, topic)
    assert served(dsn) == {}
    assert next_offset(dsn, topic) == 0
