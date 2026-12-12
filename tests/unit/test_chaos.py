import argparse
import gzip
import importlib.util
import inspect
import json
import re
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import chaos
import drill

from streamagg.trade import Agg, Trade, serialize_agg, serialize_trade

KEY_BTC_10 = ("BTC-USD", datetime(2026, 12, 12, 10, 0, tzinfo=UTC))
KEY_BTC_11 = ("BTC-USD", datetime(2026, 12, 12, 10, 1, tzinfo=UTC))
KEY_ETH_10 = ("ETH-USD", datetime(2026, 12, 12, 10, 0, tzinfo=UTC))


def trade(product, trade_id, price, size, second, minute=0):
    when = datetime(2026, 12, 12, 10, minute, 0, tzinfo=UTC).replace(
        second=int(second), microsecond=int(second % 1 * 1_000_000)
    )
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
            return httpx.Response(
                200, json={"jobs": [{"jid": "j1", "name": "agg", "state": last["state"], "start-time": 1}]}
            )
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
            window_start=KEY_BTC_11[1],
            trade_count=1,
            volume=Decimal(1),
            notional=Decimal(50),
            open_price=Decimal(50),
            high_price=Decimal(50),
            low_price=Decimal(50),
            close_price=Decimal(50),
            first_trade_id=4,
            last_trade_id=4,
        ),
        KEY_ETH_10: agg(
            product_id="ETH-USD",
            trade_count=1,
            volume=Decimal(5),
            notional=Decimal(50),
            open_price=Decimal(10),
            high_price=Decimal(10),
            low_price=Decimal(10),
            close_price=Decimal(10),
            first_trade_id=7,
            last_trade_id=7,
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
    report = chaos.compare(
        {KEY_BTC_10: agg(), KEY_ETH_10: agg(product_id="ETH-USD")}, {KEY_BTC_10: agg(), KEY_BTC_11: agg()}
    )
    assert report == chaos.Report([], [], [KEY_ETH_10], [], [KEY_BTC_11])


def test_compare_flags_equal_count_with_a_different_value():
    for field in (
        "volume",
        "notional",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "first_trade_id",
        "last_trade_id",
    ):
        wrong = agg(**{field: getattr(agg(), field) + 1})
        assert chaos.compare({KEY_BTC_10: agg()}, {KEY_BTC_10: wrong}).mismatched == [KEY_BTC_10], field


def test_serve_csv_rows_become_aggs_keyed_by_utc_window():
    text = "BTC-USD,2026-12-12 10:00:00,3,6.00000000,580.0000000000000000,100.0,110.0,90.0,90.0,1,3\n"
    assert chaos.parse_serve_csv(text) == {
        KEY_BTC_10: agg(volume=Decimal("6.00000000"), notional=Decimal("580.0000000000000000"))
    }
    assert chaos.parse_serve_csv("") == {}


def test_slice_keeps_only_trades_inside_the_first_minutes_of_the_capture():
    kept = chaos.slice_trades(TRADES, minutes=0.5)
    assert [t.trade_id for t in kept] == [1, 2, 7]
    assert chaos.slice_trades(TRADES, minutes=2) == TRADES


def test_slice_from_a_chosen_start_skips_the_refill_before_it(tmp_path):
    start = datetime(2026, 12, 12, 10, 0, 20, tzinfo=UTC)
    assert [t.trade_id for t in chaos.slice_trades(TRADES, minutes=1, start=start)] == [2, 3, 4]
    capture = tmp_path / "cap.jsonl.gz"
    with gzip.open(capture, "wt") as f:
        f.writelines(serialize_trade(t) + "\n" for t in TRADES)
    assert chaos.main(["slice", "--minutes", "0.5", "--start", "2026-12-12T10:00:20Z", str(capture)]) == 0
    out = next(tmp_path.glob("cap-from*.jsonl.gz"))
    assert [t.trade_id for t in chaos.read_capture(out)] == [2]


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


def test_replay_runs_the_capture_from_its_path_inside_the_container_with_one_hold_flag_per_product():
    cmd = chaos.replay_cmd(ROOT / "data/capture/a.jsonl.gz", {"DOGE-USD": 1200, "LTC-USD": 30})
    assert cmd[cmd.index("--file") + 1] == "/app/data/capture/a.jsonl.gz"
    assert [cmd[i + 1] for i, a in enumerate(cmd) if a == "--hold"] == ["DOGE-USD=1200", "LTC-USD=30"]


def test_job_command_passes_only_the_settings_that_were_given():
    assert chaos.job_cmd() == ["make", "job"]
    assert chaos.job_cmd(txn_timeout_ms=60000) == ["make", "job", "SINK_TXN_TIMEOUT_MS=60000"]


def test_replay_refuses_a_capture_outside_the_data_directory():
    with pytest.raises(ValueError):
        chaos.replay_cmd(Path("/elsewhere/a.jsonl.gz"), {})


def test_reset_stops_the_apps_before_touching_topics_and_starts_the_job_then_serve_last():
    run = FakeRun()
    chaos.reset(run, flink(), interval_ms=10000, sleep=lambda s: None)
    order = [
        run.index(n)
        for n in ("stop ingest serve watch", "--delete", "make topics", "truncate", "make job", "up -d --no-deps serve")
    ]
    assert order == sorted(order)
    assert run.index("CHECKPOINT_INTERVAL_MS=10000") == run.index("make job")
    joined = [" ".join(c) for c in run.cmds]
    for destructive in ("down", "volume", "kill", "pause", "compose restart", "compose rm"):
        assert not [c for c in joined if destructive in c], destructive
    for c in joined:
        if "rm -rf" in c:
            assert all(path.startswith("/flink/") for path in c.split("rm -rf")[1].split()), c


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


def ms(hour, minute, second=0):
    return datetime(2026, 12, 12, hour, minute, second, tzinfo=UTC).timestamp() * 1000


COVERED = (ms(10, 0), ms(10, 1))
KEY_BTC_9 = ("BTC-USD", datetime(2026, 12, 12, 9, 59, tzinfo=UTC))
CLEAN = chaos.Report([], [], [], [], [])


def timeout_verdict(report, down_ms, timeout_ms, pending=("streamagg-agg1m-0-12",)):
    return drill.txn_timeout_verdict(list(pending), report, down_ms, timeout_ms, COVERED)


def test_txn_timeout_is_void_when_no_pending_transaction_was_caught():
    assert timeout_verdict(CLEAN, 180000, 60000, pending=()).startswith("FAIL txn_timeout: void")
    caught = timeout_verdict(CLEAN, 180000, 60000)
    assert caught.startswith("PASS txn_timeout")
    assert "streamagg-agg1m-0-12" in caught


def test_txn_timeout_after_expiry_may_lose_only_windows_closed_in_the_pending_interval():
    in_interval, outside = KEY_BTC_10, KEY_BTC_11
    assert "case=expiry" in timeout_verdict(CLEAN, 180000, 60000)
    assert timeout_verdict(chaos.Report([], [], [in_interval], [], []), 180000, 60000).startswith("PASS")
    assert timeout_verdict(chaos.Report([], [in_interval], [], [], []), 180000, 60000).startswith("PASS")
    assert timeout_verdict(chaos.Report([], [], [outside], [], []), 180000, 60000).startswith("FAIL")
    assert timeout_verdict(chaos.Report([], [outside], [], [], []), 180000, 60000).startswith("FAIL")
    assert timeout_verdict(chaos.Report([], [], [KEY_BTC_9], [], []), 180000, 60000).startswith("FAIL")
    for bad in (
        chaos.Report([in_interval], [], [], [], []),
        chaos.Report([], [], [], [in_interval], []),
        chaos.Report([], [], [], [], [in_interval]),
    ):
        assert timeout_verdict(bad, 180000, 60000).startswith("FAIL")


def test_txn_timeout_not_exceeded_must_lose_nothing():
    assert "case=no_expiry" in timeout_verdict(CLEAN, 180000, 900000)
    assert timeout_verdict(CLEAN, 180000, 900000).startswith("PASS")
    for lossy in (chaos.Report([], [], [KEY_BTC_10], [], []), chaos.Report([], [KEY_BTC_10], [], [], [])):
        assert timeout_verdict(lossy, 180000, 900000).startswith("FAIL")
        assert timeout_verdict(lossy, 900000, 900000).startswith("FAIL")


def test_expiry_case_is_refused_when_the_pause_is_not_longer_than_the_sixty_second_timeout():
    assert drill.expiry_case(timeout_ms=60000, down_ms=180000) is True
    assert drill.expiry_case(timeout_ms=900000, down_ms=180000) is False
    for down_ms in (5000, 60000):
        with pytest.raises(ValueError):
            drill.expiry_case(timeout_ms=60000, down_ms=down_ms)


def test_txn_timeout_pauses_three_minutes_by_default():
    assert inspect.signature(drill.txn_timeout).parameters["down_s"].default == 180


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
    assert drill.verdict_clean(
        "savepoint_redeploy", chaos.Report([KEY_BTC_10], [], [], [], []), conflicts=0
    ).startswith("FAIL")


SERVE_CSV = (
    "BTC-USD,2026-12-12 10:00:00,3,6,580,100,110,90,90,1,3\n"
    "BTC-USD,2026-12-12 10:01:00,1,1,50,50,50,50,50,4,4\n"
    "ETH-USD,2026-12-12 10:00:00,1,5,50,10,10,10,10,7,7\n"
)
CAPTURE = [*TRADES, trade("BTC-USD", 5, "60", "1", 5, minute=2)]


def serve_run(serve_csv=SERVE_CSV, conflicts="0\n"):
    return FakeRun({"open_price, high_price": serve_csv, "serve_version_conflict": conflicts})


@pytest.fixture
def drained(monkeypatch):
    monkeypatch.setattr(chaos, "wait_drained", lambda run: None)


@pytest.fixture
def spark(monkeypatch):
    seen = SimpleNamespace(calls=[], codes={})

    def fake(cmd, **kwargs):
        seen.calls.append(cmd)
        return SimpleNamespace(returncode=seen.codes.get(cmd[cmd.index("--day") + 1], 0))

    monkeypatch.setattr(chaos.subprocess, "run", fake)
    return seen


def test_finish_passes_a_run_whose_closed_windows_match_the_oracle_and_ignores_the_open_window(drained, spark, capsys):
    open_window = "BTC-USD,2026-12-12 10:02:00,1,1,60,60,60,60,60,5,5\n"
    assert chaos.finish(serve_run(SERVE_CSV + open_window), CAPTURE) == 0
    assert len(spark.calls) == 1 and "2026-12-12" in spark.calls[0]
    assert "windows=3" in capsys.readouterr().out


def test_finish_fails_when_the_oracle_has_no_closed_window_even_though_serve_is_empty_too(drained, spark, capsys):
    assert chaos.finish(serve_run(""), TRADES) == 1
    assert "windows=0" in capsys.readouterr().out


@pytest.mark.parametrize(
    "serve_csv",
    [
        SERVE_CSV.replace("BTC-USD,2026-12-12 10:00:00,3,6,580", "BTC-USD,2026-12-12 10:00:00,4,7,680"),
        SERVE_CSV.replace("BTC-USD,2026-12-12 10:00:00,3,6,580,100,110,90,90,1,3\n", ""),
        SERVE_CSV + "SOL-USD,2026-12-12 10:00:00,1,1,5,5,5,5,5,9,9\n",
    ],
    ids=["duplicate", "missing", "extra"],
)
def test_finish_fails_on_any_difference_from_the_oracle(drained, spark, serve_csv):
    assert chaos.finish(serve_run(serve_csv), CAPTURE) == 1


def test_finish_fails_on_a_version_conflict_that_the_upsert_absorbed(drained, spark):
    assert chaos.finish(serve_run(conflicts="3\n"), CAPTURE) == 1


def test_finish_fails_when_a_spark_oracle_day_exits_non_zero_and_skips_spark_on_request(drained, spark):
    spark.codes["2026-12-12"] = 2
    assert chaos.finish(serve_run(), CAPTURE) == 1
    spark.calls.clear()
    assert chaos.finish(serve_run(), CAPTURE, with_spark=False) == 0
    assert spark.calls == []


def test_spark_oracle_runs_once_per_day_with_the_cutoff_ten_minutes_after_the_window_bound(spark):
    first = Trade(
        "BTC-USD",
        1,
        Decimal(1),
        Decimal(1),
        datetime(2026, 12, 12, 23, 50, tzinfo=UTC),
        datetime(2026, 12, 12, 23, 50, tzinfo=UTC),
        "replay",
    )
    spark.codes["2026-12-13"] = 3
    exits = chaos.spark_exits([first], datetime(2026, 12, 13, 0, 30, tzinfo=UTC))
    assert exits == {"2026-12-12": 0, "2026-12-13": 3}
    assert all("2026-12-13T00:40:00+00:00" in call for call in spark.calls)


class FakeReplay:
    def __init__(self, returncode=0, finished=False):
        self.returncode, self.finished = returncode, finished

    def poll(self):
        return self.returncode if self.finished else None

    def wait(self):
        return self.returncode


@pytest.fixture
def chaos_cli(monkeypatch, tmp_path, drained, spark):
    capture = tmp_path / "cap.jsonl.gz"
    with gzip.open(capture, "wt") as f:
        f.writelines(serialize_trade(t) + "\n" for t in CAPTURE)
    args = argparse.Namespace(file=capture, n=2, seed=1, min_gap=0.0, max_gap=0.0, log=tmp_path / "kills.jsonl")

    def launch(replay=None, run=None):
        monkeypatch.setattr(chaos, "sh", run or serve_run())
        client = flink()
        monkeypatch.setattr(chaos.httpx, "Client", lambda **kwargs: client)
        monkeypatch.setattr(chaos, "start_replay", lambda file, holds: replay or FakeReplay())
        return chaos.cmd_chaos(args)

    return launch


def test_chaos_command_passes_when_every_kill_ran_the_replay_exited_zero_and_the_oracle_matches(chaos_cli, capsys):
    assert chaos_cli() == 0
    assert "kills done=2 of 2" in capsys.readouterr().out


def test_chaos_command_fails_when_the_replay_ends_before_all_kills_ran(chaos_cli):
    assert chaos_cli(replay=FakeReplay(finished=True)) == 1


def test_chaos_command_fails_when_the_replay_exits_non_zero(chaos_cli):
    assert chaos_cli(replay=FakeReplay(returncode=3)) != 0


def test_drill_targets_a_standby_taskmanager_that_only_starts_under_the_drill_profile():
    block = (ROOT / "docker-compose.yml").read_text().split("\n  taskmanager-standby:\n")[1].split("\n\n")[0]
    assert re.search(r"^    profiles: \[drill\]$", block, re.MULTILINE)
    assert re.search(r"^    command: taskmanager$", block, re.MULTILINE)


def test_watermark_ms_waits_for_the_first_watermark_instead_of_crashing():
    marks = iter(["-9223372036854775808", "-9223372036854775808", "-9223372036854775808", "1797070000000"])
    naps = []

    def handler(request):
        path = request.url.path
        if path == "/jobs/overview":
            return httpx.Response(
                200, json={"jobs": [{"jid": "j1", "name": "streamagg", "state": "RUNNING", "start-time": 1}]}
            )
        if path == "/jobs/j1":
            return httpx.Response(200, json={"vertices": [{"id": "vw", "name": "TumblingEventTimeWindows -> Map"}]})
        return httpx.Response(200, json=[{"id": "0.currentInputWatermark", "value": next(marks)}])

    client = httpx.Client(base_url="http://flink", transport=httpx.MockTransport(handler))
    assert drill.watermark_ms(client, sleep=naps.append) == pytest.approx(1797070000000, abs=1)
    assert naps == [drill.METRIC_FETCH_S, 5, drill.METRIC_FETCH_S]


def test_taskmanagers_counts_registered_taskmanagers():
    def handler(request):
        return httpx.Response(200, json={"taskmanagers": [{"id": "a"}, {"id": "b"}]})

    client = httpx.Client(base_url="http://flink", transport=httpx.MockTransport(handler))
    assert drill.taskmanagers(client) == 2


def test_replay_lag_is_the_replay_position_minus_the_watermark():
    base = datetime(2026, 12, 12, 10, 34, tzinfo=UTC)
    wm_ms = datetime(2026, 12, 12, 10, 35, 10, tzinfo=UTC).timestamp() * 1000
    assert drill.replay_lag_s(base, began_s=1000.0, now_s=1100.0, wm_ms=wm_ms) == pytest.approx(30.0)


def test_idle_partition_fails_when_the_watermark_trails_the_replay_by_a_minute_or_more():
    clean = chaos.Report([], [], [], [], [])
    assert drill.idle_partition_verdict((1000, 71000), (5, 9), (20.0, 59.9), clean).startswith("PASS")
    assert drill.idle_partition_verdict((1000, 71000), (5, 9), (20.0, 60.0), clean).startswith("FAIL")
    assert drill.idle_partition_verdict((1000, 1000), (5, 9), (20.0, 20.0), clean).startswith("FAIL")
    assert drill.idle_partition_verdict((1000, 71000), (5, 5), (20.0, 20.0), clean).startswith("FAIL")
    assert drill.idle_partition_verdict(
        (1000, 71000), (5, 9), (20.0, 20.0), chaos.Report([KEY_BTC_10], [], [], [], [])
    ).startswith("FAIL")


def test_watermark_ms_returns_the_fresh_read_not_the_stale_one_the_async_metric_fetcher_serves_first():
    marks = iter(["1797070000000", "1797070070000"])

    def handler(request):
        path = request.url.path
        if path == "/jobs/overview":
            return httpx.Response(
                200, json={"jobs": [{"jid": "j1", "name": "streamagg", "state": "RUNNING", "start-time": 1}]}
            )
        if path == "/jobs/j1":
            return httpx.Response(200, json={"vertices": [{"id": "vw", "name": "TumblingEventTimeWindows -> Map"}]})
        return httpx.Response(200, json=[{"id": "0.currentInputWatermark", "value": next(marks)}])

    client = httpx.Client(base_url="http://flink", transport=httpx.MockTransport(handler))
    assert drill.watermark_ms(client, sleep=lambda s: None) == pytest.approx(1797070070000, abs=1)


def test_standby_start_never_recreates_the_jobmanager_that_runs_the_job():
    assert "--no-deps" in drill.STANDBY_UP
    assert drill.STANDBY_UP[-1] == "taskmanager-standby"


def test_old_taskmanager_log_is_read_only_from_the_taskmanager_since_the_pause():
    seen = []
    log = "x ProducerFencedException\ny\nz ProducerFencedException\n"
    assert drill.old_tm_log(lambda cmd: seen.append(cmd) or log, "2026-12-12T14:30:00+00:00") == log
    assert seen == [chaos.compose("logs", "--since", "2026-12-12T14:30:00+00:00", "taskmanager")]


def test_txn_epochs_describes_only_the_newest_agg_sink_ids_not_every_id_the_broker_remembers():
    listing = (
        TXN_LIST.splitlines()[0]
        + "\n"
        + "\n".join(f"streamagg-agg1m-0-{i}\t0\t4001\tCompleteCommit\t" for i in (9, 300, 12, 299, 296, 298, 297, 2))
    )
    described = []

    def run(cmd):
        if "list" in cmd:
            return listing
        described.append(cmd[-1])
        return DESCRIBE.replace("streamagg-agg1m-0-12", cmd[-1]).format(epoch=3)

    assert list(drill.txn_epochs(run)) == [
        "streamagg-agg1m-0-300",
        "streamagg-agg1m-0-299",
        "streamagg-agg1m-0-298",
        "streamagg-agg1m-0-297",
        "streamagg-agg1m-0-296",
    ]
    described.clear()
    assert drill.txn_epochs(run, ["streamagg-agg1m-0-299"]) == {"streamagg-agg1m-0-299": 3}
    assert described == ["streamagg-agg1m-0-299"]


def test_zombie_taskmanager_fails_before_the_pause_when_the_first_epoch_read_finds_no_agg_sink_id(monkeypatch):
    run = FakeRun({"kafka-transactions.sh": TXN_LIST.splitlines()[0] + "\n"})
    monkeypatch.setattr(drill, "sh", run)
    monkeypatch.setattr(drill, "start", lambda client, file, holds: ([], FakeReplay()))
    monkeypatch.setattr(drill, "taskmanagers", lambda client: 2)
    monkeypatch.setattr(drill, "new_checkpoint", lambda client: None)
    monkeypatch.setattr(chaos, "job_running", lambda client: True)
    monkeypatch.setattr(chaos, "settle", lambda run, trades: (chaos.Report([], [], [], [], []), None))
    line = drill.zombie_taskmanager(None, Path("capture.jsonl.gz"), pause_s=0)
    assert line.startswith("FAIL zombie_taskmanager: epoch read before the pause is empty")
    assert not any("pause" in " ".join(cmd) for cmd in run.cmds)


def test_parse_epochs_keeps_a_row_whose_last_column_is_empty_as_kafka_4_prints_it():
    real = (
        "CoordinatorId\tTransactionalId      \tProducerId\tProducerEpoch\tTransactionState\tTransactionTimeoutMs\tCurrentTransactionStartTimeMs\tTransactionDurationMs\tTopicPartitions\t\n"
        "1            \tstreamagg-agg1m-0-178\t15056     \t0            \tEmpty           \t900000              \tNone                         \tNone                 \t               \t"
    )
    assert drill.parse_epochs(real) == {"streamagg-agg1m-0-178": 0}


@pytest.fixture
def latency_cli(monkeypatch, tmp_path, drained):
    monkeypatch.setattr(chaos, "reset", lambda run, client, interval_ms: None)
    client = flink()
    monkeypatch.setattr(chaos.httpx, "Client", lambda **kwargs: client)
    monkeypatch.setattr(chaos, "start_replay", lambda file, holds: FakeReplay())
    monkeypatch.setattr(chaos, "read_shift", lambda run: 0.0)
    out = tmp_path / "latency.jsonl"

    def launch(latency_csv):
        monkeypatch.setattr(chaos, "sh", FakeRun({"first_seen_at": latency_csv}))
        return chaos.cmd_latency(
            argparse.Namespace(file=tmp_path / "cap.jsonl.gz", intervals=[5000, 10000], out=out)
        ), out.read_text().splitlines()

    return launch


def test_latency_command_fails_and_stops_when_an_interval_serves_no_windows_as_a_metaspace_dead_taskmanager_left_it(
    latency_cli,
):
    code, lines = latency_cli("")
    assert code == 1
    assert [json.loads(line)["windows"] for line in lines] == [0]


def test_latency_command_passes_every_interval_that_serves_windows(latency_cli):
    code, lines = latency_cli("1797070075,1797070000\n")
    assert code == 0
    assert [json.loads(line)["p99_s"] for line in lines] == [15.0, 15.0]


class FakeConsumer:
    def __init__(self, high, records=()):
        self.high, self.records, self.queue = high, list(records), []

    def get_watermark_offsets(self, partition, timeout, cached):
        return 0, self.high

    def assign(self, partitions):
        self.queue = [r for r in self.records if r.offset() >= partitions[0].offset]

    def poll(self, timeout):
        return self.queue.pop(0) if self.queue else None


def agg_record(offset, minute):
    raw = serialize_agg(agg(window_start=datetime(2026, 12, 12, 10, minute, tzinfo=UTC))).encode()
    return SimpleNamespace(offset=lambda: offset, value=lambda: raw, error=lambda: None)


def test_pending_window_ends_are_read_from_the_last_stable_offset_up_to_the_log_end():
    records = [agg_record(4, 0), agg_record(5, 1), agg_record(6, 2), agg_record(7, 3)]
    ends = drill.pending_window_ends_ms(FakeConsumer(7, records), FakeConsumer(5))
    assert ends == [ms(10, 2), ms(10, 3)]


@pytest.fixture
def txn_drill(monkeypatch):
    run = FakeRun({"kafka-transactions.sh": TXN_LIST})
    stuck = iter([0, 0, 3])
    seen = SimpleNamespace(run=run, checkpoint_fails=0)

    def stuck_records(log_end, stable, topic):
        value = next(stuck, 0)
        run.cmds.append(["stuck_records", str(value)])
        return value

    def new_checkpoint(client):
        if any("unpause" in " ".join(c) for c in run.cmds) and seen.checkpoint_fails:
            seen.checkpoint_fails -= 1
            raise TimeoutError("no new checkpoint")

    monkeypatch.setattr(drill, "sh", run)
    monkeypatch.setattr(drill, "start", lambda client, file, holds, txn_timeout_ms: ([], FakeReplay()))
    monkeypatch.setattr(drill, "new_checkpoint", new_checkpoint)
    monkeypatch.setattr(drill, "watermark_ms", lambda client: ms(10, 0))
    monkeypatch.setattr(drill.kafka, "read_uncommitted", lambda bootstrap: None)
    monkeypatch.setattr(drill.kafka, "read_committed", lambda bootstrap: None)
    monkeypatch.setattr(drill.kafka, "stuck_records", stuck_records)
    monkeypatch.setattr(drill, "pending_window_ends_ms", lambda log_end, stable: [ms(10, 1)])
    monkeypatch.setattr(drill.time, "sleep", lambda s: None)
    monkeypatch.setattr(chaos, "settle", lambda run, trades: (CLEAN, None))
    return seen


def test_txn_timeout_pauses_once_agg_1m_holds_an_open_transaction_and_lists_it_while_paused(txn_drill):
    run = txn_drill.run
    line = drill.txn_timeout(None, Path("capture.jsonl.gz"), 60000)
    assert line.startswith("PASS txn_timeout") and "streamagg-agg1m-0-12" in line and "tm=unpaused" in line
    assert (
        run.index("stuck_records 3")
        < run.index("pause taskmanager")
        < run.index("kafka-transactions.sh")
        < run.index("unpause taskmanager")
    )
    assert not any(c[-2:] == ["kill", "taskmanager"] for c in run.cmds)


def test_txn_timeout_kills_and_restarts_a_paused_taskmanager_that_cannot_rejoin(txn_drill):
    txn_drill.checkpoint_fails = 1
    run = txn_drill.run
    line = drill.txn_timeout(None, Path("capture.jsonl.gz"), 60000)
    assert "tm=killed_and_restarted" in line
    assert run.index("unpause taskmanager") < run.index("kill taskmanager") < run.index("start taskmanager")


def test_txn_timeout_is_void_and_never_pauses_when_no_open_transaction_with_data_appears(txn_drill, monkeypatch):
    monkeypatch.setattr(drill.kafka, "stuck_records", lambda log_end, stable, topic: 0)
    line = drill.txn_timeout(None, Path("capture.jsonl.gz"), 60000)
    assert line.startswith("FAIL txn_timeout: void")
    assert not any("pause" in " ".join(c) for c in txn_drill.run.cmds)


SELF_CANCEL_LOG = (
    "taskmanager-1  | 2026-12-12 17:04:24,817 INFO  org.apache.flink.runtime.taskexecutor.TaskExecutor           [] - The heartbeat of JobManager with id ceec2e70717ab5c7b40ff3f41542de14 timed out.\n"
    "taskmanager-1  | 2026-12-12 17:04:24,830 INFO  org.apache.flink.runtime.taskexecutor.TaskExecutor           [] - Close JobManager connection for job 63a254521e2d61346ffcdf2bb6bf3e52.\n"
    "taskmanager-1  | 2026-12-12 17:04:24,839 INFO  org.apache.flink.runtime.taskmanager.Task                    [] - Triggering cancellation of task code Source: trades -> PROCESS (1/1)#0\n"
)
FENCED_LOG = "taskmanager-1  | org.apache.kafka.common.errors.ProducerFencedException: There is a newer producer with the same transactionalId\n"
HEARTBEAT_ONLY_LOG = SELF_CANCEL_LOG.splitlines()[0] + "\n"


def zombie_line(monkeypatch, log, epochs=(3, 4), report=CLEAN):
    reads = iter([{"streamagg-agg1m-0-12": e} for e in epochs])
    monkeypatch.setattr(drill, "sh", FakeRun({"logs --since": log}))
    monkeypatch.setattr(drill, "start", lambda client, file, holds: ([], FakeReplay()))
    monkeypatch.setattr(drill, "taskmanagers", lambda client: 2)
    monkeypatch.setattr(drill, "new_checkpoint", lambda client: None)
    monkeypatch.setattr(drill, "txn_epochs", lambda run, ids=None: next(reads))
    monkeypatch.setattr(chaos, "job_running", lambda client: True)
    monkeypatch.setattr(chaos, "settle", lambda run, trades: (report, None))
    return drill.zombie_taskmanager(None, Path("capture.jsonl.gz"), pause_s=0)


def test_zombie_taskmanager_fails_when_the_old_taskmanager_shows_neither_fencing_nor_self_cancel(monkeypatch):
    line = zombie_line(monkeypatch, "")
    assert line.startswith("FAIL zombie_taskmanager:")
    assert "zombie_silenced_by=none" in line


def test_zombie_taskmanager_heartbeat_timeout_without_task_cancellation_is_not_a_self_cancel(monkeypatch):
    assert zombie_line(monkeypatch, HEARTBEAT_ONLY_LOG).startswith("FAIL zombie_taskmanager:")


def test_zombie_taskmanager_passes_on_self_cancel_after_jobmanager_heartbeat_timeout_and_names_it(monkeypatch):
    line = zombie_line(monkeypatch, SELF_CANCEL_LOG)
    assert line.startswith("PASS zombie_taskmanager:")
    assert "zombie_silenced_by=self_cancel" in line


def test_zombie_taskmanager_passes_on_producer_fencing_and_names_it(monkeypatch):
    line = zombie_line(monkeypatch, FENCED_LOG)
    assert line.startswith("PASS zombie_taskmanager:")
    assert "zombie_silenced_by=fenced" in line


def test_zombie_taskmanager_silenced_still_fails_without_an_epoch_bump_or_with_a_duplicate(monkeypatch):
    assert zombie_line(monkeypatch, SELF_CANCEL_LOG, epochs=(3, 3)).startswith("FAIL")
    dup = chaos.Report([(("BTC-USD", datetime(2026, 12, 12, 10, 1, tzinfo=UTC)), 2, 1)], [], [], [], [])
    assert zombie_line(monkeypatch, SELF_CANCEL_LOG, report=dup).startswith("FAIL")


def late_burst_line(monkeypatch, apply_exit, check_exit=0, hold_s=1200):
    monkeypatch.setattr(
        drill, "start", lambda client, file, holds: ([trade("DOGE-USD", 1, "0.1", "1", 0)], FakeReplay())
    )
    monkeypatch.setattr(chaos, "settle", lambda run, trades: (CLEAN, datetime(2026, 12, 12, 11, 0, tzinfo=UTC)))
    monkeypatch.setattr(drill, "late_records", lambda run: 6)
    monkeypatch.setattr(
        chaos, "spark_exits", lambda trades, until, apply=False: {"2026-12-12": apply_exit if apply else check_exit}
    )
    return drill.late_burst(None, Path("capture.jsonl.gz"), hold_s)


def test_late_burst_fails_when_the_spark_apply_exits_non_zero_even_if_the_next_check_passes(monkeypatch):
    line = late_burst_line(monkeypatch, apply_exit=1)
    assert line.startswith("FAIL late_burst:")
    assert "apply_exit=1" in line


def test_late_burst_passes_when_apply_and_check_both_exit_zero(monkeypatch):
    assert late_burst_line(monkeypatch, apply_exit=0).startswith("PASS late_burst:")


def load_t5_variants():
    path = Path(__file__).resolve().parents[2] / "docs/evidence/M3.1/drills/t5_variants.py"
    spec = importlib.util.spec_from_file_location("t5_variants", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_t5_settled_waits_for_a_completed_checkpoint_after_the_restore_before_a_stop_may_run(monkeypatch):
    t5 = load_t5_variants()
    calls = []

    def handler(request):
        if request.url.path == "/jobs/overview":
            return httpx.Response(
                200, json={"jobs": [{"jid": "new", "name": "agg", "state": "RUNNING", "start-time": 2}]}
            )
        calls.append(request.url.path)
        completed = {"id": 396} if len(calls) >= 3 else None
        return httpx.Response(
            200, json={"latest": {"restored": {"id": 395, "external_path": "file:/sp"}, "completed": completed}}
        )

    monkeypatch.setattr(t5.time, "sleep", lambda s: None)
    client = httpx.Client(base_url="http://flink", transport=httpx.MockTransport(handler))
    assert t5.settled(client, "old") == ("new", "RUNNING")
    assert len(calls) >= 3
