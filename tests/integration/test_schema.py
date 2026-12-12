from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal

import psycopg
import pytest

T0 = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
OLD = datetime(2020, 1, 1, tzinfo=UTC)

COLUMNS = (
    "product_id, window_start, trade_count, volume, notional, open_price, high_price, low_price, close_price,"
    " first_trade_id, last_trade_id, source"
)
INSERT = f"insert into serve.agg_1m ({COLUMNS}) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
UPSERT = (
    INSERT + " on conflict (product_id, window_start) do update set trade_count = excluded.trade_count,"
    " volume = excluded.volume, notional = excluded.notional, open_price = excluded.open_price,"
    " high_price = excluded.high_price, low_price = excluded.low_price, close_price = excluded.close_price,"
    " first_trade_id = excluded.first_trade_id, last_trade_id = excluded.last_trade_id,"
    " source = excluded.source, updated_at = now()"
    " where excluded.trade_count > serve.agg_1m.trade_count"
)


def row(
    product="BTC-USD",
    start=T0,
    count=2,
    volume="1",
    notional="100",
    o="50",
    h="60",
    low="40",
    c="55",
    first=1,
    last=2,
    source="stream",
) -> tuple:
    return (
        product,
        start,
        count,
        Decimal(volume),
        Decimal(notional),
        Decimal(o),
        Decimal(h),
        Decimal(low),
        Decimal(c),
        first,
        last,
        source,
    )


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(pg_dsn) as connection:
        yield connection
        connection.rollback()


def test_tables_and_views_exist(conn):
    found = conn.execute(
        "select table_schema || '.' || table_name from information_schema.tables"
        " where table_schema in ('serve', 'ops') order by 1"
    ).fetchall()
    assert [r[0] for r in found] == [
        "ops.alert",
        "ops.consumer_offset",
        "ops.metric",
        "ops.recon_diff",
        "ops.recon_run",
        "serve.agg_1d",
        "serve.agg_1h",
        "serve.agg_1m",
    ]


def test_consumer_offset_seeded_for_agg_1m_partition_0(conn):
    assert conn.execute("select topic, partition, next_offset from ops.consumer_offset").fetchall() == [
        ("agg_1m", 0, 0)
    ]


def test_guarded_upsert_keeps_higher_trade_count(conn):
    conn.execute(INSERT, row(count=5, volume="3", notional="300", last=5))
    conn.execute(UPSERT, row(count=3, volume="2", notional="200", last=3))
    kept = conn.execute("select trade_count, volume from serve.agg_1m").fetchall()
    assert kept == [(5, Decimal(3))]


def test_guarded_upsert_replaces_lower_trade_count_and_keeps_first_seen(conn):
    conn.execute(INSERT, row(count=3, volume="2", notional="200", last=3))
    conn.execute("update serve.agg_1m set first_seen_at = %s, updated_at = %s", (OLD, OLD))
    conn.execute(UPSERT, row(count=5, volume="3", notional="300", last=5))
    count, seen, updated = conn.execute("select trade_count, first_seen_at, updated_at from serve.agg_1m").fetchone()
    assert (count, seen) == (5, OLD)
    assert updated > OLD


BAD_ROWS = {
    "trade_count_zero": row(count=0),
    "volume_zero": row(volume="0"),
    "notional_zero": row(notional="0"),
    "window_not_on_minute": row(start=datetime(2026, 12, 12, 10, 0, 30, tzinfo=UTC)),
    "last_before_first": row(first=5, last=4),
    "low_above_high": row(h="40", low="41"),
    "unknown_source": row(source="kafka"),
    "null_close": row()[:8] + (None,) + row()[9:],
}


@pytest.mark.parametrize("bad", BAD_ROWS.values(), ids=BAD_ROWS.keys())
def test_agg_1m_rejects_bad_row(conn, bad):
    with pytest.raises((psycopg.errors.CheckViolation, psycopg.errors.NotNullViolation)):
        conn.execute(INSERT, bad)


def test_agg_1m_primary_key_rejects_duplicate(conn):
    conn.execute(INSERT, row())
    with pytest.raises(psycopg.errors.UniqueViolation):
        conn.execute(INSERT, row(count=9))


def test_consumer_offset_rejects_negative(conn):
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("update ops.consumer_offset set next_offset = -1")


def test_fenced_offset_update_touches_zero_rows_on_mismatch(conn):
    sql = "update ops.consumer_offset set next_offset = 7 where topic = 'agg_1m' and partition = 0 and next_offset = %s"
    assert conn.execute(sql, (3,)).rowcount == 0
    assert conn.execute(sql, (0,)).rowcount == 1


def test_recon_diff_rejects_unknown_kind_and_orphan_run(conn):
    insert = "insert into ops.recon_diff (run_id, product_id, window_start, kind) values (%s, 'BTC-USD', %s, %s)"
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        conn.execute(insert, ("no-such-run", T0, "stream_behind"))
    conn.rollback()
    conn.execute(
        "insert into ops.recon_run (run_id, day, end_offsets, windows_batch, windows_stream, corrected, bugs, finished_at)"
        " values ('r1', %s, '{}', 1, 1, 0, 0, %s)",
        (date(2026, 12, 12), T0),
    )
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(insert, ("r1", T0, "made_up"))


def test_alert_checks_and_identity_is_generated_always(conn):
    insert = "insert into ops.alert (raised_at, name, state, severity, message) values (%s, 'n', %s, %s, 'm')"
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(insert, (T0, "open", "warn"))
    conn.rollback()
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(insert, (T0, "firing", "fatal"))
    conn.rollback()
    with pytest.raises(psycopg.errors.GeneratedAlways):
        conn.execute(
            "insert into ops.alert (alert_id, raised_at, name, state, severity, message)"
            " values (1, %s, 'n', 'firing', 'warn', 'm')",
            (T0,),
        )


def test_metric_labels_default_to_empty_object(conn):
    conn.execute("insert into ops.metric (name, observed_at, value) values ('m', %s, 1.5)", (T0,))
    assert conn.execute("select labels from ops.metric").fetchone() == ({},)


def test_hour_view_folds_minutes_by_trade_id(conn):
    conn.execute(INSERT, row(count=2, volume="1", notional="100", o="50", h="60", low="40", c="55", first=1, last=2))
    conn.execute(
        INSERT,
        row(
            start=datetime(2026, 12, 12, 10, 1, tzinfo=UTC),
            count=3,
            volume="2",
            notional="220",
            o="56",
            h="70",
            low="54",
            c="65",
            first=3,
            last=5,
        ),
    )
    conn.execute(INSERT, row(start=datetime(2026, 12, 12, 11, 0, tzinfo=UTC), first=6, last=7))
    hours = conn.execute(
        "select hour_start, trade_count, volume, notional, open_price, high_price, low_price,"
        " close_price, first_trade_id, last_trade_id from serve.agg_1h order by hour_start"
    ).fetchall()
    assert hours[0] == (T0, 5, Decimal(3), Decimal(320), Decimal(50), Decimal(70), Decimal(40), Decimal(65), 1, 5)
    assert len(hours) == 2


def test_day_view_cuts_in_utc_whatever_the_session_zone(conn):
    conn.execute("set time zone 'Asia/Kolkata'")
    conn.execute(INSERT, row(start=datetime(2026, 12, 12, 23, 59, tzinfo=UTC), count=2, first=1, last=2))
    conn.execute(INSERT, row(start=datetime(2026, 12, 13, 0, 0, tzinfo=UTC), count=4, first=3, last=6))
    days = conn.execute("select day, trade_count from serve.agg_1d order by day").fetchall()
    assert days == [(date(2026, 12, 12), 2), (date(2026, 12, 13), 4)]
    hour = conn.execute("select hour_start from serve.agg_1h order by hour_start limit 1").fetchone()[0]
    assert hour == datetime(2026, 12, 12, 23, 0, tzinfo=UTC)
