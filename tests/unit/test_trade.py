import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from streamagg.trade import (
    PRODUCT_PARTITION,
    Agg,
    Trade,
    TradeError,
    fold,
    parse_agg,
    parse_trade,
    serialize_agg,
    serialize_trade,
    timestamp_ms,
)

TRADE_EXAMPLE = (
    '{"product_id": "ETH-USD", "trade_id": 863066251, "price": "1459.11000000", '
    '"size": "0.00029176", "time": "2026-12-12T07:32:01.087168Z", '
    '"received_at": "2026-12-12T07:42:12.012256Z", "src": "rest"}'
)
AGG_EXAMPLE = (
    '{"product_id": "ETH-USD", "window_start": "2026-12-12T07:32:00Z", "trade_count": 37, '
    '"volume": "14.34161532", "notional": "20927.1141442530000000", '
    '"open_price": "1459.11000000", "high_price": "1459.49000000", '
    '"low_price": "1458.99000000", "close_price": "1459.49000000", '
    '"first_trade_id": 863066251, "last_trade_id": 863066287}'
)


def make_trade(
    trade_id, price, size, time="2026-12-12T07:32:10.000000Z", product="ETH-USD"
):
    return parse_trade(
        json.dumps(
            {
                "product_id": product,
                "trade_id": trade_id,
                "price": price,
                "size": size,
                "time": time,
                "received_at": "2026-12-12T07:33:00.000000Z",
                "src": "ws",
            }
        )
    )


def test_partition_table_is_frozen():
    assert PRODUCT_PARTITION == {
        "BTC-USD": 0,
        "ETH-USD": 1,
        "SOL-USD": 2,
        "XRP-USD": 3,
        "DOGE-USD": 4,
        "LTC-USD": 5,
    }


def test_trade_example_parses_to_exact_values():
    trade = parse_trade(TRADE_EXAMPLE)
    assert trade == Trade(
        product_id="ETH-USD",
        trade_id=863066251,
        price=Decimal("1459.11000000"),
        size=Decimal("0.00029176"),
        time=datetime(2026, 12, 12, 7, 32, 1, 87168, tzinfo=UTC),
        received_at=datetime(2026, 12, 12, 7, 42, 12, 12256, tzinfo=UTC),
        src="rest",
    )
    assert str(trade.price) == "1459.11000000"


def test_trade_example_round_trips_unchanged():
    assert serialize_trade(parse_trade(TRADE_EXAMPLE)) == TRADE_EXAMPLE
    assert serialize_trade(parse_trade(TRADE_EXAMPLE.encode())) == TRADE_EXAMPLE


def test_agg_example_round_trips_unchanged():
    agg = parse_agg(AGG_EXAMPLE)
    assert agg.trade_count == 37
    assert agg.window_start == datetime(2026, 12, 12, 7, 32, tzinfo=UTC)
    assert serialize_agg(agg) == AGG_EXAMPLE


def test_record_timestamp_is_event_time_floored_to_ms():
    # 20799 days to 2026-12-12, plus 07:32:01 = 1797060721 s; .087168 floors to .087
    assert timestamp_ms(parse_trade(TRADE_EXAMPLE)) == 1797060721087


@pytest.mark.parametrize(
    "field,value",
    [
        ("price", 1459.11),
        ("price", "1.5e3"),
        ("price", "0"),
        ("size", "-1"),
        ("size", "NaN"),
        ("product_id", "FOO-USD"),
        ("trade_id", "5"),
        ("trade_id", True),
        ("time", "2026-12-12T07:32:01.087168+00:00"),
        ("time", "2026-12-12T07:32:01.087168"),
        ("src", "carrier-pigeon"),
    ],
)
def test_trade_rejects_contract_breaks(field, value):
    obj = json.loads(TRADE_EXAMPLE)
    obj[field] = value
    with pytest.raises(TradeError):
        parse_trade(json.dumps(obj))


def test_trade_rejects_extra_and_missing_fields():
    obj = json.loads(TRADE_EXAMPLE)
    with pytest.raises(TradeError):
        parse_trade(json.dumps({**obj, "extra": 1}))
    del obj["src"]
    with pytest.raises(TradeError):
        parse_trade(json.dumps(obj))


def test_trade_rejects_non_json():
    with pytest.raises(TradeError):
        parse_trade("{nope")


def test_agg_rejects_fractional_window_start():
    obj = json.loads(AGG_EXAMPLE)
    obj["window_start"] = "2026-12-12T07:32:30Z"
    with pytest.raises(TradeError):
        parse_agg(json.dumps(obj))


def test_fold_three_trades_out_of_order():
    # by trade_id: 10 (10.00 x 1.50), 11 (12.25 x 0.50), 12 (10.50 x 2.00)
    trades = [
        make_trade(12, "10.50", "2.00", "2026-12-12T07:32:10.000001Z"),
        make_trade(10, "10.00", "1.50", "2026-12-12T07:32:30.000000Z"),
        make_trade(11, "12.25", "0.50", "2026-12-12T07:32:05.000000Z"),
    ]
    assert fold(trades) == Agg(
        product_id="ETH-USD",
        window_start=datetime(2026, 12, 12, 7, 32, tzinfo=UTC),
        trade_count=3,
        volume=Decimal("4.00"),
        notional=Decimal("42.1250"),
        open_price=Decimal("10.00"),
        high_price=Decimal("12.25"),
        low_price=Decimal("10.00"),
        close_price=Decimal("10.50"),
        first_trade_id=10,
        last_trade_id=12,
    )


def test_fold_is_independent_of_input_order():
    trades = [make_trade(i, f"{i}.00", "1.00") for i in (3, 1, 2)]
    assert fold(trades) == fold(list(reversed(trades)))


def test_fold_single_trade_keeps_scale():
    agg = fold([make_trade(7, "2.50000000", "0.10000000")])
    assert serialize_agg(agg).count('"0.2500000000000000"') == 1  # notional, scale 16
    assert agg.open_price == agg.close_price == agg.high_price == agg.low_price


def test_fold_notional_is_exact_beyond_default_precision():
    # (10**28 + 1) * 3 has 29 digits; the default context (28) would round it
    agg = fold([make_trade(1, "10000000000000000000000000001", "3")])
    assert agg.notional == Decimal(30000000000000000000000000003)


def test_fold_serializes_without_exponent():
    agg = fold([make_trade(1, "0.00000001", "0.00000001")])
    assert '"notional": "0.0000000000000001"' in serialize_agg(agg)


def test_fold_rejects_empty_mixed_product_and_mixed_minute():
    with pytest.raises(TradeError):
        fold([])
    with pytest.raises(TradeError):
        fold([make_trade(1, "1", "1"), make_trade(2, "1", "1", product="BTC-USD")])
    with pytest.raises(TradeError):
        fold(
            [
                make_trade(1, "1", "1"),
                make_trade(2, "1", "1", "2026-12-12T07:33:00.000000Z"),
            ]
        )


def test_fold_minute_boundary_belongs_to_the_new_minute():
    agg = fold([make_trade(1, "1", "1", "2026-12-12T07:33:00.000000Z")])
    assert agg.window_start == datetime(2026, 12, 12, 7, 33, tzinfo=UTC)
