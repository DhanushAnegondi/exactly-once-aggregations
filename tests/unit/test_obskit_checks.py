import math
from datetime import UTC, datetime, timedelta

from obskit.checks import (
    RollingCount,
    check_trade,
    contiguity_gap,
    freshness_s,
    heartbeat_gap,
)

GOOD = {
    "product_id": "ETH-USD",
    "trade_id": 7,
    "price": "1.5",
    "size": "2",
    "time": "2026-12-12T07:32:01.087168Z",
    "received_at": "2026-12-12T07:42:12.012256Z",
    "src": "rest",
}


def test_complete_trade_has_no_problems() -> None:
    assert check_trade(GOOD) == []


def test_missing_and_null_fields_are_named_in_field_order() -> None:
    bad = {k: v for k, v in GOOD.items() if k != "price"} | {"src": None}
    assert check_trade(bad) == ["missing: price", "null: src"]


def test_contiguity_gap_counts_missing_ids_and_repeats() -> None:
    assert contiguity_gap(None, 5) == 0
    assert contiguity_gap(5, 6) == 0
    assert contiguity_gap(5, 9) == 3
    assert contiguity_gap(5, 5) == -1
    assert contiguity_gap(5, 3) == -3


def test_heartbeat_gap_is_the_unproduced_ids_never_negative() -> None:
    assert heartbeat_gap(last_trade_id=105, max_id=100) == 5
    assert heartbeat_gap(last_trade_id=100, max_id=100) == 0
    assert heartbeat_gap(last_trade_id=99, max_id=100) == 0


def test_freshness_is_seconds_since_last_window_end_and_infinite_when_empty() -> None:
    now = datetime(2026, 12, 12, 12, 5, 30, tzinfo=UTC)
    assert freshness_s(now, datetime(2026, 12, 12, 12, 3, 0, tzinfo=UTC)) == 150.0
    assert math.isinf(freshness_s(now, None))


def test_rolling_count_drops_events_at_or_before_the_window_edge() -> None:
    t0 = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
    rolling = RollingCount(window_s=600)
    rolling.add(t0, 2)
    rolling.add(t0 + timedelta(seconds=300), 3)
    assert rolling.total(t0 + timedelta(seconds=300)) == 5
    assert rolling.total(t0 + timedelta(seconds=600)) == 3
    assert rolling.total(t0 + timedelta(seconds=601)) == 3
    assert rolling.total(t0 + timedelta(seconds=900)) == 0
