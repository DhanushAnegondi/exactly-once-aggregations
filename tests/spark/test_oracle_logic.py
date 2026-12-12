from datetime import UTC, date, datetime
from decimal import Decimal

import psycopg
import pytest
from psycopg.rows import dict_row

from dqkit.runner import load_checks, run_checks
from streamagg import spark_oracle as oracle
from tests.spark.conftest import ROOT

DAY = date(2026, 12, 12)
T0 = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
T1 = datetime(2026, 12, 12, 10, 1, tzinfo=UTC)


def row(pid="BTC-USD", ws=T0, count=2, volume="2", price="100"):
    return {
        "product_id": pid,
        "window_start": ws,
        "trade_count": count,
        "volume": Decimal(volume),
        "notional": Decimal(volume) * Decimal(price),
        "open_price": Decimal(price),
        "high_price": Decimal(price),
        "low_price": Decimal(price),
        "close_price": Decimal(price),
        "first_trade_id": 10,
        "last_trade_id": 10 + count - 1,
    }


def keyed(*rows):
    return {(r["product_id"], r["window_start"]): r for r in rows}


def test_run_id_is_day_plus_hash_of_rows_and_ignores_order():
    a, b = row(ws=T0), row(ws=T1)
    same = oracle.run_id(DAY, [a, b])
    assert same.startswith("2026-12-12-") and len(same) > len("2026-12-12-")
    assert oracle.run_id(DAY, [b, a]) == same
    assert oracle.run_id(DAY, [a, row(ws=T1, count=3)]) != same
    assert oracle.run_id(date(2026, 12, 13), [a, b]) != same


def test_classify_names_each_kind_and_skips_equal_rows():
    stream = keyed(
        row(pid="BTC-USD", count=2),
        row(pid="ETH-USD", count=2),
        row(pid="SOL-USD", count=4),
        row(pid="XRP-USD", count=2, price="5"),
        row(pid="LTC-USD", count=2),
        row(pid="DOGE-USD", count=2),
    )
    batch = keyed(
        row(pid="BTC-USD", count=3),
        row(pid="ETH-USD", count=2),
        row(pid="SOL-USD", count=3),
        row(pid="XRP-USD", count=2, price="6"),
        row(pid="LTC-USD", count=2),
        row(pid="ADA-USD", count=1),
    )
    kinds = {d.product_id: d.kind for d in oracle.classify(stream, batch)}
    assert kinds == {
        "BTC-USD": "stream_behind",
        "SOL-USD": "stream_ahead",
        "XRP-USD": "value_mismatch",
        "DOGE-USD": "extra_in_stream",
        "ADA-USD": "missing_in_stream",
    }


def test_gate_needs_the_watermark_strictly_past_the_cutoff():
    cutoff = datetime(2026, 12, 13, 0, 10, tzinfo=UTC)
    ms = int(cutoff.timestamp() * 1000)
    assert not oracle.gate_open(None, cutoff)
    assert not oracle.gate_open(ms, cutoff)
    assert oracle.gate_open(ms + 1, cutoff)


def test_retention_refuses_a_partition_whose_real_log_start_is_trimmed_past_the_day_start():
    day_start = datetime(2026, 12, 12, tzinfo=UTC)
    begins = {0: 0, 1: 40, 2: 40, 3: 40, 4: 0}
    first_times = {
        0: datetime(2026, 12, 12, 10, 0, tzinfo=UTC),
        1: datetime(2026, 12, 11, 23, 0, tzinfo=UTC),
        2: datetime(2026, 12, 12, 0, 0, 1, tzinfo=UTC),
    }
    assert oracle.retention_refused(begins, first_times, day_start) == [2, 3]


def test_flink_watermark_is_the_minimum_over_the_window_vertex_subtasks_of_the_recorded_job(flink):
    marks = [
        {"id": "0.currentInputWatermark", "value": "2000"},
        {"id": "1.currentInputWatermark", "value": "900"},
    ]
    assert oracle.flink_watermark(f"http://127.0.0.1:{flink(marks)}") == 900
    assert oracle.flink_watermark("http://127.0.0.1:1") is None


def test_flink_watermark_is_none_while_the_window_vertex_reports_nothing(flink):
    assert oracle.flink_watermark(f"http://127.0.0.1:{flink([])}") is None


@pytest.fixture
def db(pg_dsn):
    with psycopg.connect(pg_dsn, row_factory=dict_row) as conn:
        conn.execute("truncate ops.recon_diff, ops.recon_run, ops.alert, serve.agg_1m")
        conn.commit()
        yield conn


def seed_serve(conn, r):
    conn.execute(
        "insert into serve.agg_1m (product_id, window_start, trade_count, volume, notional, open_price,"
        " high_price, low_price, close_price, first_trade_id, last_trade_id, source)"
        " values (%(product_id)s, %(window_start)s, %(trade_count)s, %(volume)s, %(notional)s, %(open_price)s,"
        " %(high_price)s, %(low_price)s, %(close_price)s, %(first_trade_id)s, %(last_trade_id)s, 'stream')",
        r,
    )
    conn.commit()


def served(conn):
    return {
        (r["product_id"], r["window_start"]): r
        for r in conn.execute("select * from serve.agg_1m order by product_id, window_start").fetchall()
    }


def apply_day(conn, stream, batch):
    return oracle.apply(
        conn, DAY, {"trades": {"0": 99}}, list(batch.values()), oracle.classify(stream, batch), len(stream)
    )


def test_apply_restates_behind_rows_inserts_missing_and_reruns_as_noop(db):
    seed_serve(db, row(pid="BTC-USD", count=1))
    first_seen = served(db)[("BTC-USD", T0)]["first_seen_at"]
    stream = keyed(row(pid="BTC-USD", count=1))
    batch = keyed(row(pid="BTC-USD", count=2), row(pid="ETH-USD", count=1, price="3000"))

    assert apply_day(db, stream, batch) is True
    rows = served(db)
    assert rows[("BTC-USD", T0)]["trade_count"] == 2 and rows[("BTC-USD", T0)]["source"] == "batch"
    assert rows[("BTC-USD", T0)]["first_seen_at"] == first_seen
    assert rows[("ETH-USD", T0)]["trade_count"] == 1
    run = db.execute("select * from ops.recon_run").fetchone()
    assert (run["windows_batch"], run["windows_stream"], run["corrected"], run["bugs"]) == (2, 1, 2, 0)
    assert run["end_offsets"] == {"trades": {"0": 99}}
    diffs = db.execute(
        "select product_id, kind, stream_row, batch_row from ops.recon_diff order by product_id"
    ).fetchall()
    assert [(d["product_id"], d["kind"]) for d in diffs] == [
        ("BTC-USD", "stream_behind"),
        ("ETH-USD", "missing_in_stream"),
    ]
    assert (
        diffs[0]["stream_row"]["trade_count"] == 1 and diffs[0]["batch_row"]["window_start"] == "2026-12-12T10:00:00Z"
    )
    assert diffs[1]["stream_row"] is None
    alert = db.execute("select name, severity, state from ops.alert").fetchall()
    assert alert == [{"name": "restatement", "severity": "warn", "state": "firing"}]

    updated = served(db)[("BTC-USD", T0)]["updated_at"]
    assert apply_day(db, keyed(*rows.values()), batch) is False
    assert db.execute("select count(*) as n from ops.recon_run").fetchone()["n"] == 1
    assert db.execute("select count(*) as n from ops.recon_diff").fetchone()["n"] == 2
    assert db.execute("select count(*) as n from ops.alert").fetchone()["n"] == 1
    assert served(db)[("BTC-USD", T0)]["updated_at"] == updated


def test_apply_records_bug_kinds_but_never_writes_them(db):
    seed_serve(db, row(pid="SOL-USD", count=5))
    stream = keyed(row(pid="SOL-USD", count=5))
    batch = keyed(row(pid="SOL-USD", count=3))

    assert apply_day(db, stream, batch) is True
    assert served(db)[("SOL-USD", T0)]["trade_count"] == 5
    assert db.execute("select kind from ops.recon_diff").fetchall() == [{"kind": "stream_ahead"}]
    run = db.execute("select corrected, bugs from ops.recon_run").fetchone()
    assert (run["corrected"], run["bugs"]) == (0, 1)
    assert db.execute("select name, severity from ops.alert").fetchall() == [{"name": "recon_bug", "severity": "page"}]


def test_apply_is_one_transaction(db):
    bad = row(pid="ETH-USD", count=1)
    bad["volume"] = Decimal(0)
    with pytest.raises(psycopg.errors.CheckViolation):
        apply_day(db, {}, keyed(row(pid="BTC-USD", count=1), bad))
    db.rollback()
    assert db.execute("select count(*) as n from ops.recon_run").fetchone()["n"] == 0
    assert db.execute("select count(*) as n from serve.agg_1m").fetchone()["n"] == 0


def test_recon_run_counts_equal_the_diff_kind_counts_the_dq_check_reads(db):
    stream = keyed(
        row(pid="BTC-USD", count=1),
        row(pid="SOL-USD", count=4),
        row(pid="XRP-USD", count=2, price="5"),
        row(pid="DOGE-USD", count=2),
    )
    batch = keyed(
        row(pid="BTC-USD", count=2),
        row(pid="SOL-USD", count=3),
        row(pid="XRP-USD", count=2, price="6"),
        row(pid="ADA-USD", count=1),
    )
    apply_day(db, stream, batch)
    kinds = sorted(d["kind"] for d in db.execute("select kind from ops.recon_diff").fetchall())
    assert kinds == sorted(["stream_behind", "missing_in_stream", "stream_ahead", "value_mismatch", "extra_in_stream"])
    run = db.execute("select corrected, bugs from ops.recon_run").fetchone()
    assert (run["corrected"], run["bugs"]) == (2, 3)
    check = load_checks(ROOT / "dq" / "checks")["recon_counts"]
    assert [r.violations for r in run_checks(db, {"recon_counts": check})] == [0]
