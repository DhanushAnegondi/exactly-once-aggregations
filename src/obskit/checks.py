import math
from collections import deque
from collections.abc import Mapping
from dataclasses import fields
from datetime import datetime, timedelta
from typing import Any

from streamagg.trade import Trade

TRADE_FIELDS = tuple(f.name for f in fields(Trade))


def check_trade(trade: Mapping[str, Any]) -> list[str]:
    problems = []
    for name in TRADE_FIELDS:
        if name not in trade:
            problems.append(f"missing: {name}")
        elif trade[name] is None:
            problems.append(f"null: {name}")
    return problems


def contiguity_gap(previous_id: int | None, trade_id: int) -> int:
    return 0 if previous_id is None else trade_id - previous_id - 1


def heartbeat_gap(last_trade_id: int, max_id: int) -> int:
    return max(0, last_trade_id - max_id)


def freshness_s(now: datetime, last_window_end: datetime | None) -> float:
    return (
        math.inf if last_window_end is None else (now - last_window_end).total_seconds()
    )


class RollingCount:
    def __init__(self, window_s: float) -> None:
        self._window = timedelta(seconds=window_s)
        self._events: deque[tuple[datetime, int]] = deque()

    def add(self, at: datetime, count: int) -> None:
        self._events.append((at, count))

    def total(self, now: datetime) -> int:
        while self._events and self._events[0][0] <= now - self._window:
            self._events.popleft()
        return sum(count for _, count in self._events)
