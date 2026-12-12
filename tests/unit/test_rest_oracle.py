import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import rest_oracle

T0 = datetime(2026, 12, 12, 10, 35, tzinfo=UTC)


def trade(tid, seconds):
    return rest_oracle.Trade(trade_id=tid, time=T0 + timedelta(seconds=seconds), price=Decimal(1), size=Decimal(1))


def test_contiguity_reports_a_gap_at_the_start_edge_of_the_range():
    fetched = {t.trade_id: t for t in [trade(10, -30), trade(13, 5), trade(14, 20)]}
    gaps = rest_oracle.check_contiguity("BTC-USD", [fetched[13], fetched[14]], fetched)
    assert any("10" in g and "13" in g for g in gaps)


def test_contiguity_reports_a_gap_at_the_end_edge_of_the_range():
    fetched = {t.trade_id: t for t in [trade(12, -30), trade(13, 5), trade(16, 70)]}
    gaps = rest_oracle.check_contiguity("BTC-USD", [fetched[13]], fetched)
    assert any("13" in g and "16" in g for g in gaps)


def test_contiguity_is_clean_when_neighbours_are_present():
    fetched = {t.trade_id: t for t in [trade(12, -30), trade(13, 5), trade(14, 70)]}
    assert rest_oracle.check_contiguity("BTC-USD", [fetched[13]], fetched) == []


def rest(pages):
    calls = iter(pages)

    def handler(request):
        return httpx.Response(200, json=next(calls))

    return httpx.Client(transport=httpx.MockTransport(handler))


def row(tid, seconds):
    return {"trade_id": tid, "time": (T0 + timedelta(seconds=seconds)).isoformat(), "price": "1", "size": "1"}


def test_fetch_raises_when_rest_runs_out_before_the_range_start():
    client = rest([[row(20, 30)], []])
    with pytest.raises(RuntimeError, match="short"):
        rest_oracle.fetch_product_trades(client, "http://cb", "BTC-USD", T0, T0 + timedelta(minutes=1), [0.0])


def test_fetch_raises_when_the_cursor_stops_moving():
    client = rest([[row(20, 30)], [row(20, 30)]])
    with pytest.raises(RuntimeError, match="short"):
        rest_oracle.fetch_product_trades(client, "http://cb", "BTC-USD", T0, T0 + timedelta(minutes=1), [0.0])
