import json
import re
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Context, Decimal, Inexact
from typing import Any

PRODUCT_PARTITION: dict[str, int] = {
    "BTC-USD": 0,
    "ETH-USD": 1,
    "SOL-USD": 2,
    "XRP-USD": 3,
    "DOGE-USD": 4,
    "LTC-USD": 5,
}
SOURCES = frozenset({"ws", "rest", "replay"})

INT64_MAX = 2**63 - 1
PLAIN_DECIMAL = re.compile(r"[0-9]+(\.[0-9]+)?")
EXACT = Context(prec=60, traps=[Inexact])
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class TradeError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Trade:
    product_id: str
    trade_id: int
    price: Decimal
    size: Decimal
    time: datetime
    received_at: datetime
    src: str


@dataclass(frozen=True, slots=True)
class Agg:
    product_id: str
    window_start: datetime
    trade_count: int
    volume: Decimal
    notional: Decimal
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    first_trade_id: int
    last_trade_id: int


def _object(raw: str | bytes, fields: Iterable[str]) -> dict[str, Any]:
    try:
        obj = json.loads(raw)
    except ValueError as e:
        raise TradeError(f"not JSON: {e}") from e
    if not isinstance(obj, dict) or obj.keys() != set(fields):
        raise TradeError(f"expected exactly fields {sorted(fields)}")
    return obj


def _int(obj: dict[str, Any], key: str, low: int) -> int:
    value = obj[key]
    if type(value) is not int or not low <= value <= INT64_MAX:
        raise TradeError(f"{key}: expected int >= {low}, got {value!r}")
    return value


def _decimal(obj: dict[str, Any], key: str) -> Decimal:
    value = obj[key]
    if not isinstance(value, str) or not PLAIN_DECIMAL.fullmatch(value):
        raise TradeError(f"{key}: expected plain decimal string, got {value!r}")
    return Decimal(value)


def _positive(obj: dict[str, Any], key: str) -> Decimal:
    value = _decimal(obj, key)
    if value <= 0:
        raise TradeError(f"{key}: expected > 0, got {value}")
    return value


def _instant(obj: dict[str, Any], key: str) -> datetime:
    value = obj[key]
    if not isinstance(value, str) or not value.endswith("Z"):
        raise TradeError(f"{key}: expected ISO 8601 UTC with Z, got {value!r}")
    try:
        return datetime.fromisoformat(value)
    except ValueError as e:
        raise TradeError(f"{key}: {e}") from e


def _product(obj: dict[str, Any]) -> str:
    if obj["product_id"] not in PRODUCT_PARTITION:
        raise TradeError(f"product_id: unknown {obj['product_id']!r}")
    return obj["product_id"]


def _minute(value: datetime) -> datetime:
    return value.replace(second=0, microsecond=0)


def _plain(value: Decimal) -> str:
    return format(value, "f")


def _micros(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_trade(raw: str | bytes) -> Trade:
    obj = _object(
        raw, ("product_id", "trade_id", "price", "size", "time", "received_at", "src")
    )
    if obj["src"] not in SOURCES:
        raise TradeError(f"src: expected one of {sorted(SOURCES)}, got {obj['src']!r}")
    return Trade(
        product_id=_product(obj),
        trade_id=_int(obj, "trade_id", 0),
        price=_positive(obj, "price"),
        size=_positive(obj, "size"),
        time=_instant(obj, "time"),
        received_at=_instant(obj, "received_at"),
        src=obj["src"],
    )


def serialize_trade(trade: Trade) -> str:
    return json.dumps(
        {
            "product_id": trade.product_id,
            "trade_id": trade.trade_id,
            "price": _plain(trade.price),
            "size": _plain(trade.size),
            "time": _micros(trade.time),
            "received_at": _micros(trade.received_at),
            "src": trade.src,
        }
    )


def timestamp_ms(trade: Trade) -> int:
    delta = trade.time - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


def parse_agg(raw: str | bytes) -> Agg:
    obj = _object(raw, Agg.__slots__)
    window_start = _instant(obj, "window_start")
    if window_start != _minute(window_start):
        raise TradeError(
            f"window_start: expected whole minute, got {obj['window_start']!r}"
        )
    agg = Agg(
        product_id=_product(obj),
        window_start=window_start,
        trade_count=_int(obj, "trade_count", 1),
        volume=_positive(obj, "volume"),
        notional=_positive(obj, "notional"),
        open_price=_decimal(obj, "open_price"),
        high_price=_decimal(obj, "high_price"),
        low_price=_decimal(obj, "low_price"),
        close_price=_decimal(obj, "close_price"),
        first_trade_id=_int(obj, "first_trade_id", 0),
        last_trade_id=_int(obj, "last_trade_id", 0),
    )
    if agg.last_trade_id < agg.first_trade_id:
        raise TradeError("last_trade_id: expected >= first_trade_id")
    return agg


def serialize_agg(agg: Agg) -> str:
    out: dict[str, Any] = {}
    for key, value in asdict(agg).items():
        if isinstance(value, Decimal):
            out[key] = _plain(value)
        elif isinstance(value, datetime):
            out[key] = value.strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            out[key] = value
    return json.dumps(out)


def fold(trades: Iterable[Trade]) -> Agg:
    ordered = sorted(trades, key=lambda t: t.trade_id)
    if not ordered:
        raise TradeError("fold: no trades")
    first, last = ordered[0], ordered[-1]
    window_start = _minute(first.time)
    for t in ordered:
        if t.product_id != first.product_id or _minute(t.time) != window_start:
            raise TradeError(
                f"fold: trade {t.trade_id} is outside ({first.product_id}, {window_start.isoformat()})"
            )
    volume = Decimal(0)
    notional = Decimal(0)
    for t in ordered:
        volume = EXACT.add(volume, t.size)
        notional = EXACT.add(notional, EXACT.multiply(t.price, t.size))
    prices = [t.price for t in ordered]
    return Agg(
        product_id=first.product_id,
        window_start=window_start,
        trade_count=len(ordered),
        volume=volume,
        notional=notional,
        open_price=first.price,
        high_price=max(prices),
        low_price=min(prices),
        close_price=last.price,
        first_trade_id=first.trade_id,
        last_trade_id=last.trade_id,
    )
