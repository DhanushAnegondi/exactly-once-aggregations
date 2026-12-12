import json
import logging
import math
from datetime import timedelta

import httpx
import pytest
from obskit_fakes import T0, FakeClock, FakeStore

from obskit.alert import AlertRow, Obs, webhook_notifier

LAG = "watermark_lag_s"


def make() -> tuple[Obs, FakeStore, FakeClock, list[AlertRow]]:
    store, clock, sent = FakeStore(), FakeClock(), []
    return Obs(store, clock, sent.append), store, clock, sent


def test_metric_is_written_with_labels_and_the_injected_time() -> None:
    obs, store, _, _ = make()
    obs.metric("serve_lag_s", 1.5, {"topic": "agg_1m"})
    assert store.metrics == [("serve_lag_s", {"topic": "agg_1m"}, T0, 1.5)]


def test_threshold_is_strict_and_a_state_change_writes_one_row_each() -> None:
    obs, store, _, sent = make()
    obs.alert(LAG, 60.0)
    assert store.alerts == []
    obs.alert(LAG, 61.0)
    obs.alert(LAG, 70.0)
    obs.alert(LAG, 1300.0)
    obs.alert(LAG, 10.0)
    seen = [(a.state, a.severity, a.value, a.threshold) for a in store.alerts]
    assert seen == [
        ("firing", "warn", 61.0, 60.0),
        ("firing", "page", 1300.0, 1200.0),
        ("resolved", "page", 10.0, 1200.0),
    ]
    assert sent == store.alerts


def test_hold_requires_a_continuous_breach_and_a_dip_restarts_it() -> None:
    obs, store, clock, _ = make()
    obs.alert("ingest_gap", 1.0)
    clock.advance(5)
    obs.alert("ingest_gap", 0.0)
    clock.advance(7)
    obs.alert("ingest_gap", 1.0)
    clock.advance(9)
    obs.alert("ingest_gap", 1.0)
    assert store.alerts == []
    clock.advance(1)
    obs.alert("ingest_gap", 1.0)
    assert [(a.state, a.severity) for a in store.alerts] == [("firing", "page")]


def test_labels_keep_separate_state() -> None:
    obs, store, _, _ = make()
    obs.alert("freshness_s", 200.0, {"product_id": "BTC-USD"})
    obs.alert("freshness_s", 200.0, {"product_id": "ETH-USD"})
    obs.alert("freshness_s", 10.0, {"product_id": "BTC-USD"})
    assert [(a.labels["product_id"], a.state) for a in store.alerts] == [
        ("BTC-USD", "firing"),
        ("ETH-USD", "firing"),
        ("BTC-USD", "resolved"),
    ]


def test_state_seeded_from_the_store_survives_a_restart() -> None:
    obs, store, _, _ = make()
    store.seeded[(LAG, ())] = ("firing", "warn")
    obs.alert(LAG, 70.0)
    assert store.alerts == []
    obs.alert(LAG, 1.0)
    assert [a.state for a in store.alerts] == ["resolved"]


def test_infinite_value_is_stored_as_null() -> None:
    obs, store, _, _ = make()
    obs.alert("freshness_s", math.inf, {"product_id": "BTC-USD"})
    assert store.alerts[0].value is None
    obs.observe("freshness_s", math.inf, {"product_id": "BTC-USD"})
    assert store.metrics == []


def test_observe_writes_the_metric_and_alerts_only_for_ruled_names() -> None:
    obs, store, _, _ = make()
    obs.observe("checkpoint_size_bytes", 99.0)
    obs.observe(LAG, 61.0)
    assert [m[0] for m in store.metrics] == ["checkpoint_size_bytes", LAG]
    assert len(store.alerts) == 1


def test_unknown_rule_is_rejected() -> None:
    obs, _, _, _ = make()
    with pytest.raises(ValueError, match="no_such_rule"):
        obs.alert("no_such_rule", 1.0)


def test_prune_deletes_metrics_older_than_fourteen_days() -> None:
    obs, store, _, _ = make()
    obs.prune()
    assert store.pruned == [T0 - timedelta(days=14)]


def row() -> AlertRow:
    return AlertRow(T0, LAG, {"a": "b"}, "firing", "warn", 61.0, 60.0, "m")


def test_webhook_posts_the_alert_as_json() -> None:
    bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    webhook_notifier("http://hook.test/secret-token", client)(row())
    assert bodies == [
        {
            "raised_at": "2026-12-12T12:00:00+00:00",
            "name": LAG,
            "labels": {"a": "b"},
            "state": "firing",
            "severity": "warn",
            "value": 61.0,
            "threshold": 60.0,
            "message": "m",
        }
    ]


@pytest.mark.parametrize("fail", ["status", "connect"])
def test_webhook_failure_is_logged_without_the_url(
    fail: str, caplog: pytest.LogCaptureFixture
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if fail == "connect":
            raise httpx.ConnectError(f"cannot reach {request.url}")
        return httpx.Response(500)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with caplog.at_level(logging.WARNING, logger="obskit"):
        webhook_notifier("http://hook.test/secret-token", client)(row())
    assert "webhook_failed" in caplog.text
    assert "secret-token" not in caplog.text


def test_prune_runs_at_most_once_an_hour() -> None:
    obs, store, clock, _ = make()
    obs.prune()
    clock.advance(3599)
    obs.prune()
    assert len(store.pruned) == 1
    clock.advance(1)
    obs.prune()
    assert len(store.pruned) == 2


def test_a_failed_alert_insert_leaves_the_state_unset_so_the_next_call_retries() -> None:
    obs, store, _, sent = make()
    real = store.add_alert
    store.add_alert = lambda row: (_ for _ in ()).throw(RuntimeError("db down"))
    with pytest.raises(RuntimeError, match="db down"):
        obs.alert(LAG, 61.0)
    store.add_alert = real
    obs.alert(LAG, 61.0)
    assert [a.state for a in store.alerts] == ["firing"]
    assert len(sent) == 1
