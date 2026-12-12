import json
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import chaos
import drill

from streamagg.trade import Agg, Trade

KEY_BTC_10 = ("BTC-USD", datetime(2026, 12, 12, 10, 0, tzinfo=UTC))
KEY_BTC_11 = ("BTC-USD", datetime(2026, 12, 12, 10, 1, tzinfo=UTC))
KEY_ETH_10 = ("ETH-USD", datetime(2026, 12, 12, 10, 0, tzinfo=UTC))


def trade(product, trade_id, price, size, second, minute=0):
    when = datetime(2026, 12, 12, 10, minute, 0, tzinfo=UTC).replace(second=int(second), microsecond=int(second % 1 * 1_000_000))
    return Trade(product, trade_id, Decimal(price), Decimal(size), when, when, "replay")


TRADES = [
    trade("BTC-USD", 1, "100", "2", 5),
    trade("BTC-USD", 2, "110", "1", 30),
    trade("BTC-USD", 3, "90", "3", 59.5),
    trade("BTC-USD", 4, "50", "1", 1, minute=1),
    trade("ETH-USD", 7, "10", "5", 10),
]


def agg(**overrides):
    fields = {
        "product_id": "BTC-USD",
        "window_start": KEY_BTC_10[1],
        "trade_count": 3,
        "volume": Decimal(6),
        "notional": Decimal(580),
        "open_price": Decimal(100),
        "high_price": Decimal(110),
        "low_price": Decimal(90),
        "close_price": Decimal(90),
        "first_trade_id": 1,
        "last_trade_id": 3,
    }
    return Agg(**{**fields, **overrides})


class FakeRun:
    def __init__(self, outputs=None):
        self.cmds = []
        self.outputs = {"ps --status running": "serve\n", **(outputs or {})}

    def __call__(self, cmd):
        self.cmds.append(cmd)
        for needle, out in self.outputs.items():
            if needle in " ".join(cmd):
                return out
        return ""

    def index(self, needle):
        return next(i for i, c in enumerate(self.cmds) if needle in " ".join(c))


def flink(job_states=("RUNNING", "CANCELED", "RUNNING"), checkpoint_ids=None):
    states = iter(job_states)
    ids = iter(checkpoint_ids or range(1, 1000))
    last = {"state": "RUNNING", "id": 0}
    seen = []

    def handler(request):
        seen.append((request.method, request.url.path))
        if request.url.path == "/jobs/overview":
            if request.method == "GET":
                last["state"] = next(states, last["state"])
            return httpx.Response(200, json={"jobs": [{"jid": "j1", "name": "agg", "state": last["state"], "start-time": 1}]})
        if request.method == "PATCH":
            return httpx.Response(202, json={})
        if request.url.path == "/jobs/j1/checkpoints":
            last["id"] = next(ids, last["id"])
            return httpx.Response(200, json={"latest": {"completed": {"id": last["id"]}}, "history": []})
        return httpx.Response(404)

    client = httpx.Client(base_url="http://flink", transport=httpx.MockTransport(handler))
    client.seen = seen
    return client


def test_closed_until_is_the_last_minute_boundary_the_watermark_has_reached():
    ten_01 = datetime(2026, 12, 12, 10, 1, tzinfo=UTC)
    ten_00 = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
    assert chaos.closed_until([trade("BTC-USD", 1, "1", "1", 1.5, minute=1)]) == ten_00
    assert chaos.closed_until([trade("BTC-USD", 1, "1", "1", 2.0, minute=1)]) == ten_01
    mixed = [trade("BTC-USD", 1, "1", "1", 59, minute=1), trade("ETH-USD", 2, "1", "1", 0.5, minute=2)]
    assert chaos.closed_until(mixed) == ten_01


def test_oracle_folds_each_product_minute_and_drops_windows_still_open():
    full = chaos.oracle_from_trades(TRADES)
    assert full == {
        KEY_BTC_10: agg(),
        KEY_BTC_11: agg(
            window_start=KEY_BTC_11[1], trade_count=1, volume=Decimal(1), notional=Decimal(50),
            open_price=Decimal(50), high_price=Decimal(50), low_price=Decimal(50), close_price=Decimal(50),
            first_trade_id=4, last_trade_id=4,
        ),
        KEY_ETH_10: agg(
            product_id="ETH-USD", trade_count=1, volume=Decimal(5), notional=Decimal(50),
            open_price=Decimal(10), high_price=Decimal(10), low_price=Decimal(10), close_price=Decimal(10),
            first_trade_id=7, last_trade_id=7,
        ),
    }
    closed = chaos.oracle_from_trades(TRADES, until=datetime(2026, 12, 12, 10, 1, tzinfo=UTC))
    assert set(closed) == {KEY_BTC_10, KEY_ETH_10}


def test_compare_of_equal_tables_is_ok_even_when_decimal_scales_differ():
    serve = {KEY_BTC_10: agg(volume=Decimal("6.00000000"), notional=Decimal("580.0000000000000000"))}
    report = chaos.compare({KEY_BTC_10: agg()}, serve)
    assert report.ok
    assert report == chaos.Report([], [], [], [], [])


def test_compare_calls_a_count_above_the_oracle_a_duplicate_only():
    serve = {KEY_BTC_10: agg(trade_count=4, volume=Decimal(7))}
    report = chaos.compare({KEY_BTC_10: agg()}, serve)
    assert report == chaos.Report([KEY_BTC_10], [], [], [], [])
    assert not report.ok


def test_compare_calls_a_count_below_the_oracle_short_not_duplicate():
    report = chaos.compare({KEY_BTC_10: agg()}, {KEY_BTC_10: agg(trade_count=2, last_trade_id=2)})
    assert report == chaos.Report([], [KEY_BTC_10], [], [], [])


def test_compare_separates_missing_windows_from_extra_windows():
    report = chaos.compare({KEY_BTC_10: agg(), KEY_ETH_10: agg(product_id="ETH-USD")}, {KEY_BTC_10: agg(), KEY_BTC_11: agg()})
    assert report == chaos.Report([], [], [KEY_ETH_10], [], [KEY_BTC_11])


def test_compare_flags_equal_count_with_a_different_value():
    for field in ("volume", "notional", "open_price", "high_price", "low_price", "close_price", "first_trade_id", "last_trade_id"):
        wrong = agg(**{field: getattr(agg(), field) + 1})
        assert chaos.compare({KEY_BTC_10: agg()}, {KEY_BTC_10: wrong}).mismatched == [KEY_BTC_10], field


def test_serve_csv_rows_become_aggs_keyed_by_utc_window():
    text = "BTC-USD,2026-12-12 10:00:00,3,6.00000000,580.0000000000000000,100.0,110.0,90.0,90.0,1,3\n"
    assert chaos.parse_serve_csv(text) == {KEY_BTC_10: agg(volume=Decimal("6.00000000"), notional=Decimal("580.0000000000000000"))}
    assert chaos.parse_serve_csv("") == {}


def test_slice_keeps_only_trades_inside_the_first_minutes_of_the_capture():
    kept = chaos.slice_trades(TRADES, minutes=0.5)
    assert [t.trade_id for t in kept] == [1, 2, 7]
    assert chaos.slice_trades(TRADES, minutes=2) == TRADES


def test_p99_is_the_nearest_rank_value():
    assert chaos.p99(range(1, 101)) == 99
    assert chaos.p99(range(1, 11)) == 10
    assert chaos.p99([3, 1, 2]) == 3
    assert chaos.p99([5]) == 5
    assert chaos.p99([]) is None


def test_latency_is_first_seen_minus_window_end_minus_the_replay_shift():
    rows = [(1000.0 + 60 + 44 + 500, 1000.0), (1000.0 + 120 + 30 + 500, 1060.0)]
    assert chaos.latencies(rows, shift_s=500.0) == [44.0, 30.0]


def test_replay_shift_is_the_smallest_received_minus_event_time():
    template = (
        '{{"product_id": "{}", "trade_id": 1, "price": "1", "size": "1", "time": "{}",'
        ' "received_at": "{}", "src": "replay"}}'
    )
    first = [
        template.format("BTC-USD", "2026-12-12T10:00:00.000000Z", "2026-12-13T10:00:07.000000Z"),
        template.format("ETH-USD", "2026-12-12T10:00:02.000000Z", "2026-12-13T10:00:07.500000Z"),
    ]
    assert chaos.replay_shift(first) == 86400 + 5.5


def test_wait_drained_outlasts_two_slow_checkpoint_intervals_of_silence():
    outputs = iter(["1"] * 4 + ["2"] * 40)
    calls = []

    def run(cmd):
        calls.append(cmd)
        return next(outputs)

    chaos.wait_drained(run, sleep=lambda s: None, step_s=15)
    assert (len(calls) - 5) * 15 >= 120


def test_kill_schedule_is_deterministic_per_seed_and_rotates_targets():
    first = chaos.kill_schedule(seed=7, n=20)
    assert first == chaos.kill_schedule(seed=7, n=20)
    assert first != chaos.kill_schedule(seed=8, n=20)
    assert [k.target for k in first] == [("taskmanager", "kafka", "serve")[i % 3] for i in range(20)]
    assert all(20.0 <= k.delay_s <= 60.0 for k in first)
    assert len({k.delay_s for k in first}) > 1


def test_commands_name_the_service_and_the_file_inside_the_container():
    assert chaos.kill_cmds("taskmanager") == (
        ["docker", "compose", "kill", "taskmanager"],
        ["docker", "compose", "start", "taskmanager"],
    )
    assert chaos.kill_cmds("serve")[1] == ["docker", "compose", "--profile", "app", "start", "serve"]
    assert chaos.replay_cmd(ROOT / "data/capture/a.jsonl.gz", {"DOGE-USD": 1200}) == [
        "docker", "compose", "--profile", "app", "run", "--rm", "--no-deps", "ingest",
        "streamagg-ingest", "replay", "--file", "/app/data/capture/a.jsonl.gz", "--hold", "DOGE-USD=1200",
    ]
    cutoff = datetime(2026, 12, 12, 10, 11, tzinfo=UTC)
    assert chaos.spark_cmd("2026-12-12", cutoff, apply=True) == [
        "docker", "compose", "--profile", "batch", "run", "--rm", "spark",
        "/opt/streamagg/src/streamagg/spark_oracle.py", "--day", "2026-12-12",
        "--cutoff", "2026-12-12T10:11:00+00:00", "--apply",
    ]
    assert chaos.job_cmd(5000, 60000) == ["make", "job", "CHECKPOINT_INTERVAL_MS=5000", "SINK_TXN_TIMEOUT_MS=60000"]
    assert chaos.job_cmd() == ["make", "job"]


def test_replay_refuses_a_capture_outside_the_data_directory():
    with pytest.raises(ValueError):
        chaos.replay_cmd(Path("/elsewhere/a.jsonl.gz"), {})


def test_reset_stops_the_apps_before_touching_topics_and_starts_the_job_then_serve_last():
    run = FakeRun()
    chaos.reset(run, flink(), interval_ms=10000, sleep=lambda s: None)
    order = [run.index(n) for n in ("stop ingest serve watch", "--delete", "make topics", "truncate", "make job", "up -d serve")]
    assert order == sorted(order)
    assert run.index("CHECKPOINT_INTERVAL_MS=10000") == run.index("make job")
    forbidden = ("down", "volume", "rm", "kill", "pause", "restart")
    assert not [c for c in run.cmds if any(f in c for f in forbidden)]


def test_reset_cancels_the_running_job_through_rest():
    client = flink()
    chaos.reset(FakeRun(), client, sleep=lambda s: None)
    assert ("PATCH", "/jobs/j1") in client.seen


def test_reset_truncates_serve_and_ops_data_but_rewinds_the_offset_instead_of_dropping_it():
    run = FakeRun()
    chaos.reset(run, flink(), sleep=lambda s: None)
    sql = " ".join(run.cmds[run.index("truncate")])
    for table in ("serve.agg_1m", "ops.metric", "ops.alert", "ops.recon_diff", "ops.recon_run"):
        assert table in sql
    assert "update ops.consumer_offset set next_offset = 0" in sql
    assert "drop" not in sql.lower()


def test_chaos_kills_then_starts_each_target_and_logs_every_kill(tmp_path):
    run = FakeRun()
    log = tmp_path / "kills.jsonl"
    chaos.run_chaos(run, flink(("RUNNING",)), chaos.kill_schedule(seed=1, n=4), log, sleep=lambda s: None)
    kills = [c[-1] for c in run.cmds if "kill" in c]
    starts = [c[-1] for c in run.cmds if "start" in c]
    assert kills == starts == ["taskmanager", "kafka", "serve", "taskmanager"]
    for target in kills:
        assert run.index(f"kill {target}") < run.index(f"start {target}")
    lines = [json.loads(line) for line in log.read_text().splitlines()]
    assert [(r["seq"], r["target"]) for r in lines] == list(enumerate(kills, 1))
    assert all(datetime.fromisoformat(r["ts"]).tzinfo for r in lines)


def test_chaos_polls_until_a_checkpoint_newer_than_the_one_at_the_kill_completes(tmp_path):
    client = flink(("RUNNING",), checkpoint_ids=[5, 5, 5, 6])
    chaos.run_chaos(FakeRun(), client, chaos.kill_schedule(seed=1, n=1), tmp_path / "k.jsonl", sleep=lambda s: None)
    assert client.seen.count(("GET", "/jobs/j1/checkpoints")) >= 4


def test_chaos_fails_loudly_when_the_job_never_recovers(tmp_path):
    client = flink(job_states=["RUNNING"] + ["RESTARTING"] * 10_000)
    with pytest.raises(TimeoutError):
        chaos.run_chaos(FakeRun(), client, chaos.kill_schedule(seed=1, n=1), tmp_path / "k.jsonl", sleep=lambda s: None)


TXN_LIST = (
        "TransactionalId\tCoordinator\tProducerId\tTransactionState\t\n"
        "streamagg-agg1m-0-12    \t0\t4001\tOngoing    \t\n"
        "streamagg-agg1m-0-11    \t0\t4001\tCompleteCommit\t\n"
        "streamagg-late-0-4      \t0\t4002\tPrepareCommit\t\n"
        "other-1                 \t0\t4003\tOngoing    \t"
)


def test_pending_transactions_are_the_sink_ids_not_yet_committed():
    assert drill.pending_transactions(TXN_LIST, "streamagg-agg1m") == ["streamagg-agg1m-0-12"]
    assert drill.pending_transactions(TXN_LIST, "streamagg") == ["streamagg-agg1m-0-12", "streamagg-late-0-4"]


DESCRIBE = (
        "CoordinatorId\tTransactionalId\tProducerId\tProducerEpoch\tTransactionState\tTransactionTimeoutMs\t\n"
        "0\tstreamagg-agg1m-0-12\t4001\t{epoch}\tOngoing\t900000\tNone\tNone"
)


def test_epoch_bumped_needs_the_same_id_with_a_higher_epoch():
    before = drill.parse_epochs(DESCRIBE.format(epoch=3))
    assert before == {"streamagg-agg1m-0-12": 3}
    assert drill.epoch_bumped(before, drill.parse_epochs(DESCRIBE.format(epoch=4)))
    assert not drill.epoch_bumped(before, drill.parse_epochs(DESCRIBE.format(epoch=3)))
    assert not drill.epoch_bumped(before, {"another-id": 9})


def test_verdict_line_is_one_line_with_status_name_and_evidence():
    assert drill.verdict("idle_partition", True, "dup=0 missing=0") == "PASS idle_partition: dup=0 missing=0"
    assert drill.verdict("late_burst", False, "late=0") == "FAIL late_burst: late=0"


def test_txn_timeout_is_void_when_no_pending_transaction_was_caught():
    clean = chaos.Report([], [], [], [], [])
    assert drill.txn_timeout_verdict([], clean, down_ms=5000, timeout_ms=60000).startswith("FAIL txn_timeout: void")
    caught = drill.txn_timeout_verdict(["streamagg-agg1m-0-12"], clean, down_ms=5000, timeout_ms=60000)
    assert caught.startswith("PASS txn_timeout")
    assert "streamagg-agg1m-0-12" in caught


def test_txn_timeout_inside_the_timeout_must_lose_nothing_and_past_it_may_miss_only_pending_windows():
    missing = chaos.Report([], [], [KEY_BTC_10], [], [])
    assert drill.txn_timeout_verdict(["t"], missing, down_ms=5000, timeout_ms=60000).startswith("FAIL")
    assert drill.txn_timeout_verdict(["t"], missing, down_ms=180000, timeout_ms=60000).startswith("PASS")
    for bad in (
        chaos.Report([KEY_BTC_10], [], [], [], []),
        chaos.Report([], [], [], [KEY_BTC_10], []),
        chaos.Report([], [], [], [], [KEY_BTC_10]),
    ):
        assert drill.txn_timeout_verdict(["t"], bad, down_ms=180000, timeout_ms=60000).startswith("FAIL")


def test_late_burst_hold_past_lateness_must_reach_trades_late_and_be_corrected():
    assert drill.late_burst_verdict(hold_s=1200, late_records=14, check_exit=0).startswith("PASS")
    assert drill.late_burst_verdict(hold_s=1200, late_records=0, check_exit=0).startswith("FAIL")
    assert drill.late_burst_verdict(hold_s=1200, late_records=14, check_exit=1).startswith("FAIL")
    assert drill.late_burst_verdict(hold_s=300, late_records=0, check_exit=0).startswith("PASS")
    assert drill.late_burst_verdict(hold_s=300, late_records=3, check_exit=0).startswith("FAIL")


def test_savepoint_path_is_read_from_the_stop_output_and_conflicts_must_be_zero():
    out = "Suspending job abc ...\nSavepoint completed. Path: file:/flink/savepoints/savepoint-abc-123\n"
    assert drill.savepoint_path(out) == "file:/flink/savepoints/savepoint-abc-123"
    with pytest.raises(ValueError):
        drill.savepoint_path("no savepoint here")
    clean = chaos.Report([], [], [], [], [])
    assert drill.verdict_clean("savepoint_redeploy", clean, conflicts=0).startswith("PASS")
    assert drill.verdict_clean("savepoint_redeploy", clean, conflicts=2).startswith("FAIL")
    assert drill.verdict_clean("savepoint_redeploy", chaos.Report([KEY_BTC_10], [], [], [], []), conflicts=0).startswith("FAIL")
