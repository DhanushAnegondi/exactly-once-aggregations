from datetime import datetime, timedelta

import httpx
from obskit_fakes import T0, FakeClock, FakeConsumer, FakeMessage, FakeStore

from obskit.__main__ import Recorded, Watch, tick
from obskit.alert import Obs
from obskit.checks import RollingCount

NOW_MS = int(T0.timestamp() * 1000)
JOB = {"jid": "j1", "name": "streamagg", "state": "RUNNING", "start-time": 1}
CHECKPOINTS = {
    "summary": {
        "end_to_end_duration": {"p99": 20000},
        "checkpointed_size": {"max": 2048},
        "alignment_buffered": {"max": 0},
    },
    "history": [],
}
ROUTES = {
    "/jobs/j1/checkpoints": CHECKPOINTS,
    "/jobs/j1": {"vertices": [{"id": "vw", "name": "win-agg-1m"}]},
    "/jobs/j1/vertices/vw/watermarks": [
        {"id": "0.currentOutputWatermark", "value": str(NOW_MS - 30_000)}
    ],
    "/jobs/j1/vertices/vw/subtasks/metrics": [],
}


def flink(jobs: list[dict], down: bool = False) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        if down:
            raise httpx.ConnectError("refused")
        path = request.url.raw_path.decode()
        body = {"jobs": jobs} if path == "/jobs/overview" else ROUTES[path]
        return httpx.Response(200, json=body)

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://flink")


def watch(
    client: httpx.Client, recorded: list[Recorded] | None = None
) -> tuple[Watch, FakeStore]:
    store, clock = FakeStore(), FakeClock()
    ends = {"BTC-USD": T0 - timedelta(seconds=30)}
    return (
        Watch(
            obs=Obs(store, clock),
            clock=clock,
            flink=client,
            probe=FakeConsumer([FakeMessage(NOW_MS - 10_000)], marks=(0, 5)),
            log_end=FakeConsumer([], marks=(0, 5)),
            late=FakeConsumer([FakeMessage(1), FakeMessage(2), None]),
            products=("BTC-USD", "ETH-USD"),
            next_offset=lambda: 3,
            window_ends=lambda: ends,
            late_counts=RollingCount(600),
            recorded=lambda: recorded or [],
        ),
        store,
    )


def values(store: FakeStore) -> dict[str, float]:
    return {m[0]: m[3] for m in store.metrics if not m[1]}


def test_healthy_tick_writes_every_metric_and_alerts_on_slow_checkpoint_and_empty_product() -> (
    None
):
    w, store = watch(flink([JOB]))
    tick(w)
    assert values(store) == {
        "job_not_running": 0.0,
        "checkpoint_duration_p99_ms": 20000.0,
        "checkpoint_size_bytes": 2048.0,
        "checkpoint_alignment_bytes": 0.0,
        "checkpoint_failures_5m": 0.0,
        "watermark_lag_s": 30.0,
        "serve_lag_s": 10.0,
        "stuck_records": 0.0,
        "late_trades_10m": 2.0,
    }
    assert [
        (m[1]["product_id"], m[3]) for m in store.metrics if m[0] == "freshness_s"
    ] == [("BTC-USD", 30.0)]
    fired = [(a.name, a.labels.get("product_id"), a.severity) for a in store.alerts]
    assert fired == [
        ("checkpoint_duration_p99_ms", None, "page"),
        ("late_trades_10m", None, "warn"),
        ("freshness_s", "ETH-USD", "warn"),
    ]


def test_unreachable_flink_pages_job_down_and_the_kafka_probes_still_run() -> None:
    w, store = watch(flink([], down=True))
    tick(w)
    assert (store.alerts[0].name, store.alerts[0].severity) == ("job_not_running", "page")
    assert values(store)["serve_lag_s"] == 10.0
    assert "checkpoint_size_bytes" not in values(store)


def test_a_failed_job_pages_and_skips_checkpoint_metrics() -> None:
    w, store = watch(flink([{**JOB, "state": "FAILED"}]))
    tick(w)
    assert values(store)["job_not_running"] == 1.0
    assert store.alerts[0].name == "job_not_running"
    assert "checkpoint_size_bytes" not in values(store)


def at(seconds_ago: float) -> datetime:
    return T0 - timedelta(seconds=seconds_ago)


def alerts_for(recorded: list[Recorded], name: str) -> list[tuple[str, str, str]]:
    w, store = watch(flink([JOB]), recorded)
    tick(w)
    return [(a.name, a.severity, a.state) for a in store.alerts if a.name == name]


def test_tick_pages_on_a_recorded_serve_conflict_and_dq_violation() -> None:
    recorded = [
        Recorded("serve_version_conflict", {}, at(5), 2.0),
        Recorded("dq_violations", {"check": "agg_gap"}, at(3600), 1.0),
    ]
    assert alerts_for(recorded, "serve_version_conflict") == [
        ("serve_version_conflict", "page", "firing")
    ]
    assert alerts_for(recorded, "dq_violations") == [("dq_violations", "page", "firing")]


def test_tick_stays_quiet_on_a_clean_dq_run_and_a_zero_gap() -> None:
    recorded = [
        Recorded("dq_violations", {"check": "agg_gap"}, at(3600), 0.0),
        Recorded("ingest_gap", {"product_id": "BTC-USD"}, at(1), 0.0),
    ]
    w, store = watch(flink([JOB]), recorded)
    tick(w)
    assert not [a for a in store.alerts if a.name in ("dq_violations", "ingest_gap")]


def test_a_recorded_ingest_gap_pages_after_the_ten_second_hold() -> None:
    w, store = watch(
        flink([JOB]), [Recorded("ingest_gap", {"product_id": "BTC-USD"}, at(0), 3.0)]
    )
    tick(w)
    assert not [a for a in store.alerts if a.name == "ingest_gap"]
    w.clock.advance(10)
    tick(w)
    assert [(a.name, a.labels) for a in store.alerts if a.name == "ingest_gap"] == [
        ("ingest_gap", {"product_id": "BTC-USD"})
    ]


def test_heartbeat_age_over_ten_seconds_pages_and_a_silent_ingest_is_infinitely_old() -> None:
    fresh = Recorded("ingest_heartbeat_age_s", {"product_id": "BTC-USD"}, at(1), 11.0)
    silent = Recorded("ingest_heartbeat_age_s", {"product_id": "ETH-USD"}, at(120), 0.5)
    w, store = watch(flink([JOB]), [fresh, silent])
    tick(w)
    got = {a.labels["product_id"] for a in store.alerts if a.name == "ingest_heartbeat_age_s"}
    assert got == {"BTC-USD", "ETH-USD"}


def test_an_old_serve_conflict_resolves() -> None:
    w, store = watch(flink([JOB]), [Recorded("serve_version_conflict", {}, at(3600), 2.0)])
    store.seeded[("serve_version_conflict", ())] = ("firing", "page")
    tick(w)
    assert [a.state for a in store.alerts if a.name == "serve_version_conflict"] == ["resolved"]
