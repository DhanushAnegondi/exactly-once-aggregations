import json
import logging
import math
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Literal, Protocol

import httpx
import psycopg
from psycopg.types.json import Jsonb

log = logging.getLogger("obskit")

Severity = Literal["warn", "page"]
METRIC_RETENTION = timedelta(days=14)
PRUNE_EVERY = timedelta(hours=1)


@dataclass(frozen=True, slots=True)
class Rule:
    tiers: tuple[tuple[Severity, float], ...]
    hold_s: float = 0.0


# design s11; a value must be strictly above a tier's threshold, held for hold_s, to fire it
RULES: dict[str, Rule] = {
    "watermark_lag_s": Rule((("warn", 60.0), ("page", 1200.0))),
    "checkpoint_duration_p99_ms": Rule((("page", 15_000.0),)),
    "checkpoint_failures_5m": Rule((("page", 0.0),)),
    "late_trades_10m": Rule((("warn", 0.0),)),
    "late_dropped": Rule((("page", 0.0),)),
    "serve_lag_s": Rule((("page", 120.0),)),
    "stuck_records": Rule((("page", 0.0),), hold_s=90.0),
    "ingest_gap": Rule((("page", 0.0),), hold_s=10.0),
    "ingest_heartbeat_age_s": Rule((("page", 10.0),)),
    "freshness_s": Rule((("warn", 180.0),)),
    "serve_version_conflict": Rule((("page", 0.0),)),
    "dq_violations": Rule((("page", 0.0),)),
    "job_not_running": Rule((("page", 0.0),)),
    "restatement": Rule((("warn", 0.0),)),
}


@dataclass(frozen=True, slots=True)
class AlertRow:
    raised_at: datetime
    name: str
    labels: Mapping[str, str]
    state: Literal["firing", "resolved"]
    severity: Severity
    value: float | None
    threshold: float | None
    message: str


class Store(Protocol):
    def add_metric(
        self, name: str, labels: Mapping[str, str], observed_at: datetime, value: float
    ) -> None: ...
    def add_alert(self, row: AlertRow) -> None: ...
    def last_alert(
        self, name: str, labels: Mapping[str, str]
    ) -> tuple[str, Severity] | None: ...
    def prune_metrics(self, older_than: datetime) -> int: ...


class PgStore:
    def __init__(self, conn: psycopg.Connection) -> None:
        self._conn = conn

    def add_metric(
        self, name: str, labels: Mapping[str, str], observed_at: datetime, value: float
    ) -> None:
        self._conn.execute(
            "insert into ops.metric (name, labels, observed_at, value) values (%s, %s, %s, %s)"
            " on conflict (name, labels, observed_at) do nothing",
            (name, Jsonb(dict(labels)), observed_at, value),
        )

    def add_alert(self, row: AlertRow) -> None:
        self._conn.execute(
            "insert into ops.alert (raised_at, name, labels, state, severity, value, threshold, message)"
            " values (%s, %s, %s, %s, %s, %s, %s, %s)",
            (
                row.raised_at,
                row.name,
                Jsonb(dict(row.labels)),
                row.state,
                row.severity,
                row.value,
                row.threshold,
                row.message,
            ),
        )

    def last_alert(
        self, name: str, labels: Mapping[str, str]
    ) -> tuple[str, Severity] | None:
        found = self._conn.execute(
            "select state, severity from ops.alert where name = %s and labels = %s"
            " order by alert_id desc limit 1",
            (name, Jsonb(dict(labels))),
        ).fetchone()
        return None if found is None else (found[0], found[1])

    def prune_metrics(self, older_than: datetime) -> int:
        return self._conn.execute(
            "delete from ops.metric where observed_at < %s", (older_than,)
        ).rowcount


Key = tuple[str, tuple[tuple[str, str], ...]]


class Obs:
    def __init__(
        self,
        store: Store,
        clock: Callable[[], datetime],
        notify: Callable[[AlertRow], None] | None = None,
    ) -> None:
        self._store, self._clock, self._notify = store, clock, notify
        self._state: dict[Key, Severity | None] = {}
        self._breach_since: dict[Key, datetime] = {}
        self._pruned_at: datetime | None = None

    def metric(
        self, name: str, value: float, labels: Mapping[str, str] | None = None
    ) -> None:
        self._store.add_metric(name, labels or {}, self._clock(), value)

    def observe(
        self, name: str, value: float, labels: Mapping[str, str] | None = None
    ) -> None:
        if math.isfinite(value):
            self.metric(name, value, labels)
        if name in RULES:
            self.alert(name, value, labels)

    def alert(
        self, name: str, value: float, labels: Mapping[str, str] | None = None
    ) -> None:
        rule = RULES.get(name)
        if rule is None:
            raise ValueError(f"no alert rule named {name!r}")
        labels = dict(labels or {})
        key: Key = (name, tuple(sorted(labels.items())))
        now = self._clock()
        current = self._current(key, labels)
        breached = [tier for tier in rule.tiers if value > tier[1]]
        if not breached:
            self._breach_since.pop(key, None)
            target = None
        else:
            since = self._breach_since.setdefault(key, now)
            held = (now - since).total_seconds() >= rule.hold_s
            target = breached[-1][0] if held else current
        if target == current:
            return
        severity = target or current
        assert severity is not None
        threshold = dict(rule.tiers)[severity]
        self._emit(
            key,
            target,
            AlertRow(
                raised_at=now,
                name=name,
                labels=labels,
                state="firing" if target else "resolved",
                severity=severity,
                value=value if math.isfinite(value) else None,
                threshold=threshold,
                message=f"{name} {value} {'above' if target else 'back under'} {threshold}",
            ),
        )

    def prune(self) -> None:
        now = self._clock()
        if self._pruned_at is not None and now - self._pruned_at < PRUNE_EVERY:
            return
        self._pruned_at = now
        self._store.prune_metrics(now - METRIC_RETENTION)

    def _current(self, key: Key, labels: Mapping[str, str]) -> Severity | None:
        if key not in self._state:
            last = self._store.last_alert(key[0], labels)
            self._state[key] = last[1] if last and last[0] == "firing" else None
        return self._state[key]

    def _emit(self, key: Key, target: Severity | None, row: AlertRow) -> None:
        self._store.add_alert(row)
        self._state[key] = target
        log.warning(
            "alert %s",
            json.dumps({**asdict(row), "raised_at": row.raised_at.isoformat()}),
        )
        if self._notify is not None:
            self._notify(row)


def webhook_notifier(url: str, client: httpx.Client) -> Callable[[AlertRow], None]:
    def notify(row: AlertRow) -> None:
        payload = {**asdict(row), "raised_at": row.raised_at.isoformat()}
        try:
            client.post(url, json=payload).raise_for_status()
        except httpx.HTTPError as e:
            log.warning("webhook_failed error=%s", type(e).__name__)

    return notify
