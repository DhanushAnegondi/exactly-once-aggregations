import secrets
from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal

import psycopg
from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from psycopg.rows import dict_row

from dqkit.runner import load_checks, run_checks
from streamagg.trade import Agg, Trade, fold, serialize_trade, timestamp_ms
from tests.integration.conftest import BOOTSTRAP, ROOT

DAY = "2026-12-11"
CUTOFF = "2026-12-11T10:15:00Z"
DEFAULT_CUTOFF_MS = int(datetime(2026, 12, 12, 0, 10, tzinfo=UTC).timestamp() * 1000)
CHECKS = load_checks(ROOT / "dq" / "checks")
CONTAINER_KAFKA = "kafka:19092"
AGG_FIELDS = list(Agg.__slots__)


def trade(product, trade_id, price, size, at, src="ws"):
    time = datetime.fromisoformat(f"{at}+00:00")
    return Trade(product, trade_id, Decimal(price), Decimal(size), time, time, src)


def produce(topic, batches):
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "transactional.id": f"t-{secrets.token_hex(4)}"})
    producer.init_transactions()
    for trades, commit in batches:
        producer.begin_transaction()
        for t in trades:
            producer.produce(topic, key=t.product_id, value=serialize_trade(t), partition=0, timestamp=timestamp_ms(t))
        producer.flush()
        producer.commit_transaction() if commit else producer.abort_transaction()


def serve_rows(dsn):
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return conn.execute(
            f"select {', '.join(AGG_FIELDS)}, source from serve.agg_1m order by product_id, window_start"
        ).fetchall()


def count(dsn, table):
    with psycopg.connect(dsn) as conn:
        return conn.execute(f"select count(*) from {table}").fetchone()[0]


def args_for(topic, *extra):
    return ("--day", DAY, "--cutoff", CUTOFF, "--topic", topic["trades"], "--bootstrap", CONTAINER_KAFKA, *extra)


def gated_args(topic, flink_url, *extra):
    return ("--day", DAY, "--topic", topic["trades"], "--bootstrap", CONTAINER_KAFKA, "--flink-url", flink_url, *extra)


BTC_AM = [
    trade("BTC-USD", 1, "100.5", "0.5", f"{DAY}T10:00:05.123456"),
    trade("BTC-USD", 2, "101", "0.25", f"{DAY}T10:00:30"),
    trade("BTC-USD", 3, "99.75", "1", f"{DAY}T10:00:59.999999"),
]
BTC_PM = [
    trade("BTC-USD", 4, "100", "2", f"{DAY}T10:01:00"),
    trade("BTC-USD", 5, "100.25", "1", f"{DAY}T10:01:20"),
]
ETH = trade("ETH-USD", 7, "3000.1", "0.1", f"{DAY}T10:00:10")
ETH_LATE = trade("ETH-USD", 9, "3001", "0.1", f"{DAY}T10:00:20")
BEFORE_DAY = trade("BTC-USD", 0, "90", "1", "2026-12-10T23:59:59.500000")
AFTER_SCOPE = trade("ETH-USD", 8, "3002", "1", f"{DAY}T10:30:00")
DUP_OF_2 = trade("BTC-USD", 2, "101", "0.25", f"{DAY}T10:00:30", src="rest")


def test_day_recompute_equals_fold_applies_once_and_picks_up_a_late_trade(oracle, clean_pg, topics):
    topic = topics()
    produce(topic["trades"], [([BEFORE_DAY, *BTC_AM, ETH], True), (BTC_PM, True), ([AFTER_SCOPE], True)])
    expected = [fold(BTC_AM), fold(BTC_PM), fold([ETH])]

    dry = oracle(*args_for(topic))
    assert dry.returncode == 1, dry.stdout + dry.stderr
    assert "duplicates=0" in dry.stdout and "missing_in_stream" in dry.stdout
    assert count(clean_pg, "serve.agg_1m") == 0

    applied = oracle(*args_for(topic, "--apply"))
    assert applied.returncode == 0, applied.stdout + applied.stderr
    rows = serve_rows(clean_pg)
    assert [{k: r[k] for k in AGG_FIELDS} for r in rows] == [asdict(a) for a in expected]
    assert {r["source"] for r in rows} == {"batch"}
    pm = rows[1]
    assert (pm["trade_count"], pm["volume"], pm["notional"], pm["high_price"]) == (
        2,
        Decimal(3),
        Decimal("300.25"),
        Decimal("100.25"),
    )
    assert (rows[0]["volume"], rows[0]["notional"], rows[2]["notional"]) == (
        Decimal("1.75"),
        Decimal("175.25"),
        Decimal("300.01"),
    )

    again = oracle(*args_for(topic, "--apply"))
    assert again.returncode == 0, again.stdout + again.stderr
    assert count(clean_pg, "ops.recon_run") == 1
    assert oracle(*args_for(topic)).returncode == 0

    produce(topic["trades"], [([ETH_LATE], True)])
    late = oracle(*args_for(topic, "--apply"))
    assert late.returncode == 0, late.stdout + late.stderr
    assert count(clean_pg, "ops.recon_run") == 2
    with psycopg.connect(clean_pg, row_factory=dict_row) as conn:
        diffs = conn.execute(
            "select d.product_id, d.kind, d.stream_row from ops.recon_diff d join ops.recon_run r using (run_id)"
            " order by r.finished_at desc, d.product_id limit 1"
        ).fetchall()
    assert [(d["product_id"], d["kind"], d["stream_row"]["trade_count"]) for d in diffs] == [
        ("ETH-USD", "stream_behind", 1)
    ]
    eth = serve_rows(clean_pg)[2]
    assert (eth["trade_count"], eth["volume"], eth["notional"], eth["close_price"]) == (
        2,
        Decimal("0.2"),
        Decimal("600.11"),
        Decimal(3001),
    )
    with psycopg.connect(clean_pg) as conn:
        assert [r.violations for r in run_checks(conn, {"recon_counts": CHECKS["recon_counts"]})] == [0]
        assert conn.execute("select count(*) from ops.recon_run where corrected > 0").fetchone()[0] == 2


def test_any_duplicate_trade_key_refuses_the_run_and_writes_nothing(oracle, clean_pg, topics):
    topic = topics()
    produce(topic["trades"], [([*BTC_AM, DUP_OF_2], True)])

    run = oracle(*args_for(topic, "--apply"))
    assert run.returncode == 4, run.stdout + run.stderr
    assert "duplicates=1" in run.stdout
    assert count(clean_pg, "serve.agg_1m") == 0 and count(clean_pg, "ops.recon_run") == 0


def test_gate_open_runs_the_day_when_the_watermark_is_past_the_cutoff_and_serve_is_caught_up(
    oracle, clean_pg, topics, flink_container
):
    topic = topics()
    produce(topic["trades"], [(BTC_AM, True)])
    url = flink_container([{"id": "0.currentInputWatermark", "value": str(DEFAULT_CUTOFF_MS + 1)}])

    run = oracle(*gated_args(topic, url, "--apply"))
    assert run.returncode == 0, run.stdout + run.stderr
    assert count(clean_pg, "serve.agg_1m") == 1


def test_gate_closed_when_the_watermark_is_not_past_the_cutoff(oracle, clean_pg, topics, flink_container):
    topic = topics()
    produce(topic["trades"], [(BTC_AM, True)])
    url = flink_container([{"id": "0.currentInputWatermark", "value": str(DEFAULT_CUTOFF_MS)}])

    run = oracle(*gated_args(topic, url, "--apply"))
    assert run.returncode == 2, run.stdout + run.stderr
    assert "watermark" in run.stdout and "not past" in run.stdout
    assert count(clean_pg, "serve.agg_1m") == 0 and count(clean_pg, "ops.recon_run") == 0


def test_gate_closed_when_serve_has_not_caught_up(oracle, clean_pg, topics, flink_container):
    topic = topics()
    produce(topic["trades"], [(BTC_AM, True)])
    pending = Producer({"bootstrap.servers": BOOTSTRAP})
    pending.produce(topic["agg_1m"], value="{}", partition=0)
    pending.flush()
    url = flink_container([{"id": "0.currentInputWatermark", "value": str(DEFAULT_CUTOFF_MS + 1)}])

    run = oracle(*gated_args(topic, url, "--apply"))
    assert run.returncode == 2, run.stdout + run.stderr
    assert "serve has not caught up" in run.stdout
    assert count(clean_pg, "serve.agg_1m") == 0 and count(clean_pg, "ops.recon_run") == 0


def test_cutoff_skips_only_the_watermark_check_so_a_lagging_serve_still_refuses(oracle, clean_pg, topics):
    topic = topics()
    produce(topic["trades"], [(BTC_AM, True)])
    pending = Producer({"bootstrap.servers": BOOTSTRAP})
    pending.produce(topic["agg_1m"], value="{}", partition=0)
    pending.flush()

    run = oracle(*args_for(topic, "--apply"))
    assert run.returncode == 2, run.stdout + run.stderr
    assert "serve has not caught up" in run.stdout and "watermark" not in run.stdout
    assert count(clean_pg, "serve.agg_1m") == 0 and count(clean_pg, "ops.recon_run") == 0


def test_read_committed_skips_the_aborted_transaction(oracle, clean_pg, topics):
    topic = topics(partitions=2)
    committed = trade("ETH-USD", 1, "3000", "1", f"{DAY}T10:00:10")
    aborted = trade("ETH-USD", 2, "9999", "5", f"{DAY}T10:00:20")
    produce(topic["trades"], [([aborted], False), ([committed], True)])

    run = oracle(*args_for(topic, "--apply"))
    assert run.returncode == 0, run.stdout + run.stderr
    rows = serve_rows(clean_pg)
    assert [(r["trade_count"], r["high_price"], r["volume"], r["last_trade_id"]) for r in rows] == [
        (1, Decimal(3000), Decimal(1), 1)
    ]


def test_a_trimmed_partition_refuses_the_day(oracle, clean_pg, topics):
    topic = topics()
    produce(topic["trades"], [(BTC_AM, True)])
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.list_topics(topic["trades"], timeout=10)
    trimmed = admin.delete_records([TopicPartition(topic["trades"], 0, 1)], request_timeout=15, operation_timeout=15)
    for future in trimmed.values():
        future.result(timeout=30)

    run = oracle(*args_for(topic, "--apply"))
    assert run.returncode == 3, run.stdout + run.stderr
    assert "retention" in run.stdout + run.stderr
    assert count(clean_pg, "serve.agg_1m") == 0 and count(clean_pg, "ops.recon_run") == 0


def test_an_unrepresentable_record_fails_the_run_and_writes_nothing(oracle, clean_pg, topics):
    topic = topics()
    produce(topic["trades"], [(BTC_AM, True)])
    plain = Producer({"bootstrap.servers": BOOTSTRAP})
    plain.produce(
        topic["trades"],
        value='{"product_id":"BTC-USD","trade_id":9,"price":"1.123456789","size":"1",'
        f'"time":"{DAY}T10:02:00.000000Z","received_at":"{DAY}T10:02:00.000000Z","src":"ws"}}',
        partition=0,
    )
    plain.flush()

    run = oracle(*args_for(topic, "--apply"))
    assert run.returncode == 4, run.stdout + run.stderr
    assert "rejected=1" in run.stdout
    assert count(clean_pg, "serve.agg_1m") == 0 and count(clean_pg, "ops.recon_run") == 0


def test_without_a_cutoff_a_dead_flink_refuses_the_day(oracle, clean_pg, topics):
    topic = topics()
    run = oracle(
        "--day",
        DAY,
        "--topic",
        topic["trades"],
        "--bootstrap",
        CONTAINER_KAFKA,
        "--flink-url",
        "http://127.0.0.1:1",
        "--apply",
    )
    assert run.returncode == 2, run.stdout + run.stderr
    assert "watermark" in run.stdout + run.stderr
    assert count(clean_pg, "ops.recon_run") == 0
