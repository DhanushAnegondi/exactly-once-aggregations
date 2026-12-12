from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from streamagg import serve
from streamagg.trade import Agg, TradeError

T0 = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)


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


def test_two_fires_of_one_window_collapse_to_the_higher_count():
    low, high = agg(count=2, volume="2"), agg(count=3, volume="3")
    assert serve.collapse([low, high]) == ([high], 0)
    assert serve.collapse([high, low]) == ([high], 0)


def test_collapse_orders_by_product_then_window():
    a, b, c = agg("BTC-USD", 1), agg("BTC-USD", 0), agg("ETH-USD", 0)
    rows, conflicts = serve.collapse([c, a, b])
    assert rows == [b, a, c]
    assert conflicts == 0


def test_equal_count_different_payload_is_a_conflict_and_the_first_stays():
    first, second = agg(count=2, volume="2"), agg(count=2, volume="5")
    assert serve.collapse([first, second]) == ([first], 1)


def test_equal_count_identical_payload_is_a_redelivery_not_a_conflict():
    one = agg(count=2, volume="2")
    assert serve.collapse([one, one]) == ([one], 0)


def test_conflicts_are_counted_below_the_winning_count_too():
    batch = [agg(count=2, volume="2"), agg(count=2, volume="9"), agg(count=4, volume="4")]
    rows, conflicts = serve.collapse(batch)
    assert [r.trade_count for r in rows] == [4]
    assert conflicts == 1


@pytest.mark.parametrize(
    ("outcome", "code"),
    [(serve.Fenced("zombie"), 75), (TradeError("bad"), 65), ("skipped", 69), ("drained", 0)],
)
def test_main_exit_codes(monkeypatch, outcome, code):
    def fake_run(*args, **kwargs):
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(serve, "run", fake_run)
    with pytest.raises(SystemExit) as exit_info:
        serve.main()
    assert exit_info.value.code == code
