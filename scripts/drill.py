import argparse
import re
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import chaos
import httpx
from chaos import CONFLICT_SQL, Report, Run, compose, kafka_cmd, psql_cmd, sh
from confluent_kafka import TopicPartition

from obskit import kafka
from obskit.flink import job_status, watermark_lag_s
from streamagg.timing import ALLOWED_LATENESS_MS
from streamagg.trade import parse_agg

ALLOWED_LATENESS_S = ALLOWED_LATENESS_MS / 1000
EXPIRY_TIMEOUT_MS = 60000
WINDOW_MS = 60000
WATERMARK_LAG_LIMIT_S = 60
METRIC_FETCH_S = 3
PENDING_STATES = {"Ongoing", "PrepareCommit", "PrepareAbort"}
AGG_TXN_PREFIX = "streamagg-agg1m-"
NEWEST_TXN_IDS = 5
AGG_TOPIC = "agg_1m"
HOST_BOOTSTRAP = "127.0.0.1:9092"
STANDBY_UP = compose("--profile", "drill", "up", "-d", "--no-deps", "taskmanager-standby")
WINDOWS_SQL = "copy (select count(*) from serve.agg_1m) to stdout with csv"
SELF_CANCEL = re.compile(
    r"The heartbeat of JobManager with id \S+ timed out\..*Triggering cancellation of task", re.DOTALL
)


def verdict(name: str, ok: bool, evidence: str) -> str:
    return f"{'PASS' if ok else 'FAIL'} {name}: {evidence}"


def verdict_clean(name: str, report: Report, conflicts: float) -> str:
    return verdict(name, report.ok and conflicts == 0, f"{report.summary()} serve_version_conflict={conflicts:g}")


def pending_transactions(text: str, prefix: str) -> list[str]:
    rows = [line.split() for line in text.splitlines()[1:] if line.strip()]
    return [r[0] for r in rows if r[0].startswith(prefix) and r[-1] in PENDING_STATES]


def parse_epochs(text: str) -> dict[str, int]:
    epochs, columns = {}, []
    for line in text.splitlines():
        cells = [cell.strip() for cell in line.split("\t")]
        if "TransactionalId" in cells:
            columns = cells
        elif columns and len(cells) >= len(columns):
            epochs[cells[columns.index("TransactionalId")]] = int(cells[columns.index("ProducerEpoch")])
    return epochs


def epoch_bumped(before: dict[str, int], after: dict[str, int]) -> bool:
    return any(after[k] > v for k, v in before.items() if k in after)


def expiry_case(timeout_ms: int, down_ms: int) -> bool:
    if timeout_ms <= EXPIRY_TIMEOUT_MS and down_ms <= timeout_ms:
        raise ValueError(f"down_ms={down_ms} cannot outlast timeout_ms={timeout_ms}, the drill would never show expiry")
    return down_ms > timeout_ms


def txn_timeout_verdict(
    pending: list[str], report: Report, down_ms: int, timeout_ms: int, covered_ms: tuple[float, float]
) -> str:
    if not pending:
        return verdict("txn_timeout", False, "void, no pending transaction caught, repeat")
    lo, hi = covered_ms
    lost = report.missing + report.short
    outside = [k for k in lost if not lo < k[1].timestamp() * 1000 + WINDOW_MS <= hi]
    expired = expiry_case(timeout_ms, down_ms)
    ok = not (outside or report.duplicates or report.mismatched or report.extra) if expired else report.ok
    case = "expiry" if expired else "no_expiry"
    return verdict(
        "txn_timeout",
        ok,
        f"case={case} pending={pending} down_ms={down_ms} timeout_ms={timeout_ms} lost_outside_pending_interval={len(outside)} {report.summary()}",
    )


def pending_window_ends_ms(log_end, stable) -> list[float]:
    first = stable.get_watermark_offsets(TopicPartition(AGG_TOPIC, 0), timeout=5.0, cached=False)[1]
    end = log_end.get_watermark_offsets(TopicPartition(AGG_TOPIC, 0), timeout=5.0, cached=False)[1]
    log_end.assign([TopicPartition(AGG_TOPIC, 0, first)])
    ends = []
    while (msg := log_end.poll(5.0)) is not None:
        if msg.error() is not None:
            raise RuntimeError(msg.error())
        if msg.offset() >= end:
            break
        ends.append(parse_agg(msg.value()).window_start.timestamp() * 1000 + WINDOW_MS)
    return ends


def replay_lag_s(base: datetime, began_s: float, now_s: float, wm_ms: float) -> float:
    return base.timestamp() + now_s - began_s - wm_ms / 1000


def idle_partition_verdict(
    wms: tuple[float, float], rows: tuple[float, float], lags: tuple[float, float], report: Report
) -> str:
    ok = wms[1] > wms[0] and rows[1] > rows[0] and max(lags) < WATERMARK_LAG_LIMIT_S and report.ok
    evidence = f"watermark_advance_ms={wms[1] - wms[0]:.0f} watermark_lag_s={lags[0]:.1f},{lags[1]:.1f} windows {rows[0]:g}->{rows[1]:g} {report.summary()}"
    return verdict("idle_partition", ok, evidence)


def late_burst_verdict(hold_s: float, late_records: int, check_exit: int, apply_exit: int = 0) -> str:
    expect_late = hold_s > ALLOWED_LATENESS_S
    ok = (late_records > 0) == expect_late and check_exit == 0 and apply_exit == 0
    return verdict(
        "late_burst",
        ok,
        f"hold_s={hold_s:g} trades_late={late_records} apply_exit={apply_exit} oracle_check_exit={check_exit}",
    )


def silenced_by(log: str) -> str:
    found = [
        name
        for name, hit in (("fenced", "ProducerFencedException" in log), ("self_cancel", bool(SELF_CANCEL.search(log))))
        if hit
    ]
    return ",".join(found) or "none"


def savepoint_path(out: str) -> str:
    found = re.search(r"Path: (\S+)", out)
    if not found:
        raise ValueError(f"no savepoint path in: {out!r}")
    return found.group(1)


def txn_epochs(run: Run, ids: list[str] | None = None) -> dict[str, int]:
    if ids is None:
        listed = [
            line.split()[0] for line in run(kafka_cmd("kafka-transactions.sh", "list")).splitlines()[1:] if line.strip()
        ]
        agg = [i for i in listed if i.startswith(AGG_TXN_PREFIX)]
        ids = sorted(agg, key=lambda i: int(i.rsplit("-", 1)[1]), reverse=True)[:NEWEST_TXN_IDS]
    return parse_epochs(
        "\n".join(run(kafka_cmd("kafka-transactions.sh", "describe", "--transactional-id", i)) for i in ids)
    )


def late_records(run: Run) -> int:
    out = run(
        kafka_cmd(
            "kafka-console-consumer.sh",
            "--topic",
            "trades_late",
            "--from-beginning",
            "--timeout-ms",
            "15000",
            "--consumer-property",
            "isolation.level=read_committed",
        )
    )
    return sum(line.startswith("{") for line in out.splitlines())


def old_tm_log(run: Run, since: str) -> str:
    return run(compose("logs", "--since", since, "taskmanager"))


def scalar(run: Run, sql: str) -> float:
    return float(run(psql_cmd(sql)).strip())


def watermark_ms(client: httpx.Client, sleep: Callable[[float], None] = time.sleep, polls: int = 60) -> float:
    jid = job_status(client).jid
    for _ in range(polls):
        watermark_lag_s(client, jid, datetime.now(UTC))
        sleep(METRIC_FETCH_S)
        now = datetime.now(UTC)
        lag = watermark_lag_s(client, jid, now)
        if lag is not None:
            return now.timestamp() * 1000 - lag * 1000
        sleep(5)
    raise TimeoutError("no window watermark")


def taskmanagers(client: httpx.Client) -> int:
    return len(client.get("/taskmanagers").json()["taskmanagers"])


def new_checkpoint(client: httpx.Client, sleep: Callable[[float], None] = time.sleep) -> None:
    jid = job_status(client).jid
    first = chaos.completed_checkpoint(client, jid)
    chaos.wait(
        lambda: chaos.completed_checkpoint(client, jid) > first, "no new checkpoint", sleep, timeout_s=600, step_s=0.5
    )


def start(
    client: httpx.Client,
    file: Path,
    holds: dict[str, float],
    interval_ms: int | None = None,
    txn_timeout_ms: int | None = None,
):
    chaos.reset(sh, client, interval_ms, txn_timeout_ms=txn_timeout_ms)
    return chaos.read_capture(file), chaos.start_replay(file, holds)


def idle_partition(client: httpx.Client, file: Path, hold_s: float = 180) -> str:
    trades, replay = start(client, file, {"DOGE-USD": hold_s, "LTC-USD": hold_s})
    base, began = min(t.time for t in trades), time.time()
    time.sleep(40)
    wm1, lag1, rows1 = (wm := watermark_ms(client)), replay_lag_s(base, began, time.time(), wm), scalar(sh, WINDOWS_SQL)
    time.sleep(70)
    wm2, lag2, rows2 = (wm := watermark_ms(client)), replay_lag_s(base, began, time.time(), wm), scalar(sh, WINDOWS_SQL)
    replay.wait()
    report, _ = chaos.settle(sh, trades)
    return idle_partition_verdict((wm1, wm2), (rows1, rows2), (lag1, lag2), report)


def zombie_taskmanager(client: httpx.Client, file: Path, pause_s: float = 90) -> str:
    trades, replay = start(client, file, {})
    sh(STANDBY_UP)
    chaos.wait(lambda: taskmanagers(client) >= 2, "standby did not register", time.sleep, timeout_s=120)
    new_checkpoint(client)
    before = txn_epochs(sh)
    if not before:
        replay.wait()
        return verdict(
            "zombie_taskmanager", False, "epoch read before the pause is empty, no agg sink transactional id to compare"
        )
    paused_at = datetime.now(UTC).isoformat()
    sh(compose("pause", "taskmanager"))
    time.sleep(pause_s)
    chaos.wait(lambda: chaos.job_running(client), "job did not fail over", time.sleep, timeout_s=300)
    sh(compose("unpause", "taskmanager"))
    new_checkpoint(client)
    after = txn_epochs(sh, list(before))
    log = old_tm_log(sh, paused_at)
    silenced = silenced_by(log)
    replay.wait()
    report, _ = chaos.settle(sh, trades)
    ok = epoch_bumped(before, after) and report.ok and silenced != "none"
    return verdict(
        "zombie_taskmanager",
        ok,
        f"epochs {before} -> {after} zombie_silenced_by={silenced} fenced_log_lines={log.count('ProducerFencedException')} {report.summary()}",
    )


def txn_timeout(client: httpx.Client, file: Path, timeout_ms: float = 60000, down_s: float = 180) -> str:
    timeout_ms, down_ms = int(timeout_ms), int(down_s * 1000)
    expiry_case(timeout_ms, down_ms)
    trades, replay = start(client, file, {}, txn_timeout_ms=timeout_ms)
    log_end, stable = kafka.read_uncommitted(HOST_BOOTSTRAP), kafka.read_committed(HOST_BOOTSTRAP)
    new_checkpoint(client)
    try:
        chaos.wait(
            lambda: kafka.stuck_records(log_end, stable, AGG_TOPIC) > 0,
            "no open agg_1m transaction with data",
            time.sleep,
            timeout_s=300,
            step_s=0.2,
        )
    except TimeoutError:
        replay.wait()
        return verdict("txn_timeout", False, "void, agg_1m never held an open transaction with data, repeat")
    sh(compose("pause", "taskmanager"))
    pending = pending_transactions(sh(kafka_cmd("kafka-transactions.sh", "list")), AGG_TXN_PREFIX)
    ends = pending_window_ends_ms(log_end, stable)
    time.sleep(down_s)
    sh(compose("unpause", "taskmanager"))
    tm = "unpaused"
    try:
        new_checkpoint(client)
    except TimeoutError:
        tm = "killed_and_restarted"
        for cmd in chaos.kill_cmds("taskmanager"):
            sh(cmd)
        new_checkpoint(client)
    replay.wait()
    report, _ = chaos.settle(sh, trades)
    covered = (min(ends) - 1, max(ends)) if ends else (0.0, 0.0)
    line = txn_timeout_verdict(pending, report, down_ms, timeout_ms, covered)
    return f"{line} pending_window_ends={len(ends)} pending_range_ms={covered[0] + 1:.0f}..{covered[1]:.0f} tm={tm}"


def late_burst(client: httpx.Client, file: Path, hold_s: float = 1200) -> str:
    trades, replay = start(client, file, {"DOGE-USD": hold_s})
    replay.wait()
    _, until = chaos.settle(sh, trades)
    late = late_records(sh)
    applied = max(chaos.spark_exits(trades, until, apply=True).values()) if hold_s > ALLOWED_LATENESS_S else 0
    check = max(chaos.spark_exits(trades, until).values())
    return late_burst_verdict(hold_s, late, check, applied)


def savepoint_redeploy(client: httpx.Client, file: Path) -> str:
    trades, replay = start(client, file, {})
    new_checkpoint(client)
    jid = job_status(client).jid
    path = savepoint_path(
        sh(compose("exec", "-T", "jobmanager", "flink", "stop", "--savepointPath", "file:///flink/savepoints", jid))
    )
    sh(["make", "job", f"CHECKPOINT={path}"])
    chaos.wait(lambda: chaos.job_running(client), "job did not resume", time.sleep)
    replay.wait()
    report, _ = chaos.settle(sh, trades)
    return verdict_clean("savepoint_redeploy", report, scalar(sh, CONFLICT_SQL))


DRILLS = {f.__name__: f for f in (idle_partition, zombie_taskmanager, txn_timeout, late_burst, savepoint_redeploy)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drill")
    parser.add_argument("name", choices=sorted(DRILLS))
    parser.add_argument("file", type=Path)
    parser.add_argument(
        "--param", type=float, help="the drill's first optional argument: hold_s, pause_s, timeout_ms, hold_s"
    )
    args = parser.parse_args(argv)
    extra = [] if args.param is None else [args.param]
    with httpx.Client(base_url=chaos.FLINK_URL, timeout=10) as client:
        line = DRILLS[args.name](client, args.file, *extra)
    print(line)
    return int(line.startswith("FAIL"))


if __name__ == "__main__":
    sys.exit(main())
