import sys
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import chaos

from streamagg.trade import Agg

INSERT_WINDOW = (
    "insert into serve.agg_1m (product_id, window_start, trade_count, volume, notional, open_price,"
    " high_price, low_price, close_price, first_trade_id, last_trade_id, source, first_seen_at)"
    " values ('BTC-USD', '2026-12-12 10:00:00+00', 3, 6.5, 580.25, 100, 110, 90, 90, 1, 3, 'stream',"
    " '2026-12-12 10:01:44+00')"
)


@pytest.fixture
def conn(pg_dsn):
    with closing(psycopg.connect(pg_dsn, autocommit=True)) as connection:
        yield connection


def copy_text(conn, sql):
    with conn.cursor().copy(sql) as copy:
        return b"".join(bytes(chunk) for chunk in copy).decode()


def test_serve_csv_parses_into_the_row_that_was_inserted_whatever_the_session_zone(conn):
    conn.execute(INSERT_WINDOW)
    conn.execute("set timezone = 'Asia/Kolkata'")
    start = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
    assert chaos.parse_serve_csv(copy_text(conn, chaos.SERVE_SQL)) == {
        ("BTC-USD", start): Agg(
            "BTC-USD",
            start,
            3,
            Decimal("6.5"),
            Decimal("580.25"),
            Decimal(100),
            Decimal(110),
            Decimal(90),
            Decimal(90),
            1,
            3,
        )
    }


def test_latency_rows_give_first_seen_minus_window_end(conn):
    conn.execute(INSERT_WINDOW)
    rows = [tuple(map(float, line.split(","))) for line in copy_text(conn, chaos.LATENCY_SQL).splitlines()]
    assert chaos.latencies(rows, shift_s=0.0) == [44.0]


def test_reset_sql_empties_serve_and_ops_data_keeps_the_schema_and_rewinds_the_offset(conn):
    conn.execute(INSERT_WINDOW)
    conn.execute("insert into ops.metric (name, observed_at, value) values ('x', now(), 1)")
    conn.execute(
        "insert into ops.alert (raised_at, name, state, severity, message) values (now(), 'x', 'firing', 'page', 'm')"
    )
    conn.execute("insert into ops.recon_run values ('r', '2026-12-12', '{}', 1, 1, 0, 0, now())")
    conn.execute(
        "insert into ops.recon_diff (run_id, product_id, window_start, kind)"
        " values ('r', 'BTC-USD', '2026-12-12 10:00:00+00', 'missing_in_stream')"
    )
    conn.execute("update ops.consumer_offset set next_offset = 5")
    conn.execute(chaos.RESET_SQL)
    counts = [
        conn.execute(f"select count(*) from {table}").fetchone()[0]
        for table in ("serve.agg_1m", "ops.metric", "ops.alert", "ops.recon_diff", "ops.recon_run")
    ]
    assert counts == [0, 0, 0, 0, 0]
    assert conn.execute("select topic, partition, next_offset from ops.consumer_offset").fetchall() == [
        ("agg_1m", 0, 0)
    ]


def test_progress_csv_changes_when_a_window_count_changes(conn):
    conn.execute(INSERT_WINDOW)
    before = copy_text(conn, chaos.PROGRESS_SQL)
    conn.execute("update serve.agg_1m set trade_count = 4, last_trade_id = 4, updated_at = now() + interval '1 second'")
    assert copy_text(conn, chaos.PROGRESS_SQL) != before
