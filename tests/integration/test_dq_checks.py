from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
from psycopg.types.json import Jsonb

from dqkit.__main__ import main
from dqkit.runner import Result, load_checks, record, run_checks

ROOT = Path(__file__).resolve().parents[2]
CHECKS = load_checks(ROOT / "dq" / "checks")
T0 = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
COLUMNS = (
    "product_id, window_start, trade_count, volume, notional, open_price, high_price, low_price, close_price,"
    " first_trade_id, last_trade_id, source"
)
INSERT = f"insert into serve.agg_1m ({COLUMNS}) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"


def win(product, minute, count, first, last, volume, notional, o, h, low, c):
    return (
        product,
        T0 + timedelta(minutes=minute),
        count,
        Decimal(volume),
        Decimal(notional),
        Decimal(o),
        Decimal(h),
        Decimal(low),
        Decimal(c),
        first,
        last,
        "stream",
    )


GOOD = [
    win("BTC-USD", 0, 2, 1, 2, "2", "100", "45", "55", "45", "55"),
    win("BTC-USD", 1, 3, 3, 5, "3", "150", "50", "52", "48", "48"),
    win("BTC-USD", 2, 1, 6, 6, "0.5", "25.5", "51", "51", "51", "51"),
    win("ETH-USD", 0, 4, 100, 103, "4", "400", "100", "100", "100", "100"),
]


def batch_json(w: tuple) -> dict:
    keys = (
        "product_id",
        "window_start",
        "trade_count",
        "volume",
        "notional",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "first_trade_id",
        "last_trade_id",
    )
    return {
        k: v.isoformat() if isinstance(v, datetime) else str(v) if isinstance(v, Decimal) else v
        for k, v in zip(keys, w)
    }


def add_run(conn, run_id, corrected, bugs, diffs):
    conn.execute(
        "insert into ops.recon_run (run_id, day, end_offsets, windows_batch, windows_stream, corrected, bugs, finished_at)"
        " values (%s, %s, '{}', 4, 3, %s, %s, %s)",
        (run_id, T0.date(), corrected, bugs, T0),
    )
    for window, kind in diffs:
        conn.execute(
            "insert into ops.recon_diff (run_id, product_id, window_start, kind, batch_row) values (%s, %s, %s, %s, %s)",
            (run_id, window[0], window[1], kind, Jsonb(batch_json(window))),
        )


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(pg_dsn) as connection:
        for w in GOOD:
            connection.execute(INSERT, w)
        add_run(connection, "r1", 2, 0, [(GOOD[3], "missing_in_stream"), (GOOD[1], "stream_behind")])
        yield connection
        connection.rollback()


def violations(conn, name: str) -> list[dict]:
    result = run_checks(conn, {name: CHECKS[name]})[0]
    return result.samples


def test_every_check_is_clean_on_the_good_fixture(conn):
    assert {r.name: r.violations for r in run_checks(conn, CHECKS)} == {name: 0 for name in CHECKS}


def extra_window(count=1, first=7, last=7, volume="1", notional="50", o="50", h="50", low="50", c="50"):
    return lambda conn: conn.execute(INSERT, win("BTC-USD", 3, count, first, last, volume, notional, o, h, low, c))


def lost_correction(batch_changes: dict) -> Callable:
    def apply(conn):
        window = GOOD[2]
        add_run(conn, "r2", 1, 0, [(window, "stream_behind")])
        conn.execute(
            "update ops.recon_diff set batch_row = batch_row || %s where run_id = 'r2'", (Jsonb(batch_changes),)
        )

    return apply


def update(statement: str) -> Callable:
    return lambda conn: conn.execute(statement)


def lost_window(conn):
    add_run(conn, "r2", 1, 0, [(win("SOL-USD", 0, 1, 1, 1, "1", "50", "50", "50", "50", "50"), "missing_in_stream")])


BAD = [
    ("window_contiguity", "count_too_low", extra_window(count=2, first=7, last=9, volume="2", notional="100")),
    ("trade_id_gap", "skips_an_id", extra_window(first=8, last=8)),
    ("scale_overflow", "nine_decimals", extra_window(volume="0.123456789", notional="6.17283945")),
    ("ohlc_bounds", "open_above_high", extra_window(o="61", h="60", low="40", c="55")),
    ("ohlc_bounds", "close_below_low", extra_window(o="50", h="60", low="40", c="39")),
    ("notional_bounds", "above_volume_x_high", extra_window(notional="100")),
    ("notional_bounds", "below_volume_x_low", extra_window(notional="49")),
    ("recon_counts", "corrected_off", update("update ops.recon_run set corrected = 1 where run_id = 'r1'")),
    ("recon_counts", "bugs_off", update("update ops.recon_run set bugs = 1 where run_id = 'r1'")),
    ("correction_lost", "count_below_batch", lost_correction({"trade_count": 2})),
    ("correction_lost", "same_count_other_notional", lost_correction({"notional": "26"})),
    ("correction_lost", "window_not_served", lost_window),
]


@pytest.mark.parametrize(("check", "mutate"), [(c, m) for c, _, m in BAD], ids=[f"{c}-{n}" for c, n, _ in BAD])
def test_one_bad_row_makes_exactly_its_check_return_exactly_that_key(conn, check, mutate):
    mutate(conn)
    results = {r.name: r for r in run_checks(conn, CHECKS)}
    assert results[check].violations == 1
    assert results[check].samples[0]["rule_id"] == check
    assert {n: r.violations for n, r in results.items() if n != check} == {n: 0 for n in CHECKS if n != check}


def test_check_keys_name_the_violating_window(conn):
    extra_window(first=8, last=8)(conn)
    row = violations(conn, "trade_id_gap")[0]
    assert (row["product_id"], row["window_start"]) == ("BTC-USD", T0 + timedelta(minutes=3))


def test_main_exits_1_and_records_a_metric_per_check_when_a_check_returns_rows(pg_dsn, tmp_path, monkeypatch, capsys):
    (tmp_path / "bad.sql").write_text("select 'bad' as rule_id, 7 as k")
    (tmp_path / "ok.sql").write_text("select 'ok' as rule_id where false")
    monkeypatch.setenv("PG_DSN", pg_dsn)
    monkeypatch.setenv("DQ_CHECKS_DIR", str(tmp_path))
    assert main(["run"]) == 1
    assert capsys.readouterr().out.splitlines() == ["bad 1", '  {"rule_id": "bad", "k": 7}', "ok 0"]
    with psycopg.connect(pg_dsn) as c:
        metrics = c.execute(
            "select labels, value from ops.metric where name = 'dq_violations' order by value"
        ).fetchall()
        c.execute("delete from ops.metric")
    assert metrics == [({"check": "ok"}, 0.0), ({"check": "bad"}, 1.0)]


def test_main_exits_0_on_the_shipped_checks_against_an_empty_database(pg_dsn, monkeypatch, capsys):
    monkeypatch.setenv("PG_DSN", pg_dsn)
    monkeypatch.setenv("DQ_CHECKS_DIR", str(ROOT / "dq" / "checks"))
    assert main(["run"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out == [f"{name} 0" for name in sorted(CHECKS)]
    with psycopg.connect(pg_dsn) as c:
        c.execute("delete from ops.metric")


def test_main_exits_2_when_a_check_cannot_run(pg_dsn, tmp_path, monkeypatch, capsys):
    (tmp_path / "broken.sql").write_text("select * from no_such_table")
    monkeypatch.setenv("PG_DSN", pg_dsn)
    monkeypatch.setenv("DQ_CHECKS_DIR", str(tmp_path))
    assert main(["run"]) == 2
    assert "no_such_table" in capsys.readouterr().err


def test_main_exits_2_when_the_checks_directory_holds_no_checks(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DQ_CHECKS_DIR", str(tmp_path))
    assert main(["run"]) == 2
    assert "no .sql checks" in capsys.readouterr().err


def test_record_skips_quietly_when_ops_metric_does_not_exist(conn):
    conn.execute("drop table ops.metric")
    record(conn, [Result("c", 1, [{}])], T0)
