import argparse
import csv
import gzip
import json
import random
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, fields
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import NamedTuple

import httpx

from obskit.flink import job_status
from streamagg.timing import WATERMARK_BOUND_S
from streamagg.trade import Agg, Trade, fold, parse_trade, serialize_trade

ROOT = Path(__file__).resolve().parents[1]
FLINK_URL = "http://localhost:8081"
TARGETS = ("taskmanager", "kafka", "serve")
TOPICS = ("trades", "trades_late", "agg_1m")
KAFKA_BIN = "/opt/kafka/bin/"
BOOTSTRAP = "kafka:19092"
TERMINAL = {"CANCELED", "FINISHED", "FAILED"}
SETTLE = timedelta(minutes=10)
WATERMARK_BOUND = timedelta(seconds=WATERMARK_BOUND_S)
RESET_SQL = (
    "truncate serve.agg_1m, ops.metric, ops.alert, ops.recon_diff, ops.recon_run restart identity;"
    " update ops.consumer_offset set next_offset = 0"
)
SERVE_SQL = (
    "copy (select product_id, window_start at time zone 'UTC', trade_count, volume, notional,"
    " open_price, high_price, low_price, close_price, first_trade_id, last_trade_id"
    " from serve.agg_1m) to stdout with csv"
)
LATENCY_SQL = (
    "copy (select extract(epoch from first_seen_at), extract(epoch from window_start)"
    " from serve.agg_1m where source = 'stream') to stdout with csv"
)
CONFLICT_SQL = (
    "copy (select coalesce(sum(value), 0) from ops.metric where name = 'serve_version_conflict') to stdout with csv"
)
PROGRESS_SQL = (
    "copy (select count(*), coalesce(sum(trade_count), 0), coalesce(max(updated_at)::text, '')"
    " from serve.agg_1m) to stdout with csv"
)

Run = Callable[[list[str]], str]
Key = tuple[str, datetime]


class Kill(NamedTuple):
    delay_s: float
    target: str


@dataclass(frozen=True)
class Report:
    duplicates: list[Key]
    short: list[Key]
    missing: list[Key]
    mismatched: list[Key]
    extra: list[Key]

    @property
    def ok(self) -> bool:
        return not any(getattr(self, f.name) for f in fields(self))

    def summary(self) -> str:
        return " ".join(f"{f.name}={len(getattr(self, f.name))}" for f in fields(self))


def sh(cmd: list[str]) -> str:
    return subprocess.run(cmd, cwd=ROOT, check=True, capture_output=True, text=True).stdout


def compose(*args: str) -> list[str]:
    return ["docker", "compose", *args]


def psql_cmd(sql: str) -> list[str]:
    return compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "streamagg",
        "-d",
        "streamagg",
        "-X",
        "-q",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        sql,
    )


def kill_cmds(target: str) -> tuple[list[str], list[str]]:
    profile = ["--profile", "app"] if target == "serve" else []
    return compose(*profile, "kill", target), compose(*profile, "start", target)


def replay_cmd(file: Path, holds: dict[str, float]) -> list[str]:
    inside = Path("/app/data") / Path(file).resolve().relative_to(ROOT / "data")
    hold = [arg for product, seconds in holds.items() for arg in ("--hold", f"{product}={seconds}")]
    return compose(
        "--profile",
        "app",
        "run",
        "--rm",
        "--no-deps",
        "ingest",
        "streamagg-ingest",
        "replay",
        "--file",
        str(inside),
        *hold,
    )


def spark_cmd(day: str, cutoff: datetime, apply: bool = False) -> list[str]:
    script = "/opt/streamagg/src/streamagg/spark_oracle.py"
    return compose(
        "--profile",
        "batch",
        "run",
        "--rm",
        "spark",
        script,
        "--day",
        day,
        "--cutoff",
        cutoff.isoformat(),
        *(["--apply"] if apply else []),
    )


def job_cmd(interval_ms: int | None = None, txn_timeout_ms: int | None = None) -> list[str]:
    settings = {"CHECKPOINT_INTERVAL_MS": interval_ms, "SINK_TXN_TIMEOUT_MS": txn_timeout_ms}
    return ["make", "job", *(f"{k}={v}" for k, v in settings.items() if v is not None)]


def kafka_cmd(tool: str, *args: str) -> list[str]:
    return compose("exec", "-T", "kafka", KAFKA_BIN + tool, "--bootstrap-server", BOOTSTRAP, *args)


def kill_schedule(seed: int, n: int, min_gap_s: float = 20.0, max_gap_s: float = 60.0) -> list[Kill]:
    rng = random.Random(seed)
    return [Kill(rng.uniform(min_gap_s, max_gap_s), TARGETS[i % len(TARGETS)]) for i in range(n)]


def _minute(value: datetime) -> datetime:
    return value.replace(second=0, microsecond=0)


def closed_until(trades: Iterable[Trade]) -> datetime:
    return _minute(max(t.time for t in trades) - WATERMARK_BOUND)


def oracle_from_trades(trades: Iterable[Trade], until: datetime | None = None) -> dict[Key, Agg]:
    groups = defaultdict(list)
    for t in trades:
        groups[(t.product_id, _minute(t.time))].append(t)
    return {k: fold(g) for k, g in groups.items() if until is None or k[1] + timedelta(minutes=1) <= until}


def compare(oracle: dict[Key, Agg], serve: dict[Key, Agg]) -> Report:
    duplicates, short, mismatched = [], [], []
    for key in sorted(oracle.keys() & serve.keys()):
        want, got = oracle[key], serve[key]
        if got.trade_count > want.trade_count:
            duplicates.append(key)
        elif got.trade_count < want.trade_count:
            short.append(key)
        elif got != want:
            mismatched.append(key)
    return Report(
        duplicates, short, sorted(oracle.keys() - serve.keys()), mismatched, sorted(serve.keys() - oracle.keys())
    )


def parse_serve_csv(text: str) -> dict[Key, Agg]:
    out = {}
    for row in csv.reader(text.splitlines()):
        start = datetime.fromisoformat(row[1]).replace(tzinfo=UTC)
        a = Agg(row[0], start, int(row[2]), *map(Decimal, row[3:9]), int(row[9]), int(row[10]))
        out[(a.product_id, start)] = a
    return out


def p99(values: Iterable[float]) -> float | None:
    ordered = sorted(values)
    return ordered[-(-99 * len(ordered) // 100) - 1] if ordered else None


def latencies(rows: Iterable[tuple[float, float]], shift_s: float) -> list[float]:
    return [first_seen - (window_start + 60) - shift_s for first_seen, window_start in rows]


def replay_shift(lines: Iterable[str]) -> float:
    return min((t.received_at - t.time).total_seconds() for t in map(parse_trade, lines))


def read_capture(path: Path) -> list[Trade]:
    with gzip.open(path, "rt") as f:
        return [parse_trade(line) for line in f]


def wait(
    done: Callable[[], bool], what: str, sleep: Callable[[float], None], timeout_s: float = 300, step_s: float = 5
) -> None:
    for _ in range(int(timeout_s / step_s)):
        if done():
            return
        sleep(step_s)
    raise TimeoutError(what)


def completed_checkpoint(client: httpx.Client, jid: str) -> int:
    done = (client.get(f"/jobs/{jid}/checkpoints").json().get("latest") or {}).get("completed")
    return done["id"] if done else 0


def job_running(client: httpx.Client) -> bool:
    job = job_status(client)
    return job is not None and job.state == "RUNNING"


def reset(
    run: Run,
    client: httpx.Client,
    interval_ms: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
    txn_timeout_ms: int | None = None,
) -> None:
    run(compose("--profile", "app", "stop", "ingest", "serve", "watch"))
    job = job_status(client)
    if job and job.state not in TERMINAL:
        client.patch(f"/jobs/{job.jid}", params={"mode": "cancel"}).raise_for_status()
        wait(lambda: job_status(client).state in TERMINAL, "job did not cancel", sleep)
    for topic in TOPICS:
        run(kafka_cmd("kafka-topics.sh", "--delete", "--if-exists", "--topic", topic))
    wait(
        lambda: not set(TOPICS) & set(run(kafka_cmd("kafka-topics.sh", "--list")).split()), "topics still exist", sleep
    )
    run(["make", "topics"])
    run(compose("exec", "-T", "jobmanager", "sh", "-c", "rm -rf /flink/checkpoints/* /flink/savepoints/*"))
    run(psql_cmd(RESET_SQL))
    run(job_cmd(interval_ms, txn_timeout_ms))
    wait(lambda: job_running(client), "job is not RUNNING", sleep)
    run(compose("--profile", "app", "up", "-d", "--no-deps", "serve"))


def recovered(run: Run, client: httpx.Client, target: str, jid: str, before: int) -> bool:
    if target == "serve":
        return "serve" in run(compose("--profile", "app", "ps", "--status", "running", "--services")).split()
    return job_running(client) and completed_checkpoint(client, jid) > before


def run_chaos(
    run: Run,
    client: httpx.Client,
    schedule: list[Kill],
    log: Path,
    sleep: Callable[[float], None] = time.sleep,
    stop: Callable[[], bool] = lambda: False,
) -> int:
    log.parent.mkdir(parents=True, exist_ok=True)
    done = 0
    for seq, (delay, target) in enumerate(schedule, 1):
        sleep(delay)
        if stop():
            break
        jid = job_status(client).jid
        before = completed_checkpoint(client, jid)
        killed_at, began = datetime.now(UTC), time.monotonic()
        took = None
        try:
            kill, start = kill_cmds(target)
            run(kill)
            run(start)
            wait(partial(recovered, run, client, target, jid, before), f"{target} did not recover", sleep)
            took = round(time.monotonic() - began, 1)
        finally:
            with log.open("a") as f:
                f.write(
                    json.dumps({"seq": seq, "target": target, "ts": killed_at.isoformat(), "recovered_s": took}) + "\n"
                )
        done += 1
    return done


def only_closed(table: dict[Key, Agg], until: datetime) -> dict[Key, Agg]:
    return {k: v for k, v in table.items() if k[1] + timedelta(minutes=1) <= until}


def verify(run: Run, trades: list[Trade], until: datetime) -> Report:
    serve = parse_serve_csv(run(psql_cmd(SERVE_SQL)))
    return compare(oracle_from_trades(trades, until), only_closed(serve, until))


def spark_exits(trades: list[Trade], until: datetime, apply: bool = False) -> dict[str, int]:
    first, last = min(t.time for t in trades).date(), (until - timedelta(minutes=1)).date()
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    return {
        str(d): subprocess.run(spark_cmd(str(d), until + SETTLE, apply), cwd=ROOT, check=False).returncode for d in days
    }


def wait_drained(
    run: Run,
    sleep: Callable[[float], None] = time.sleep,
    quiet_polls: int = 10,
    step_s: float = 15,
    timeout_s: float = 900,
) -> None:
    seen: list[str] = []

    def quiet() -> bool:
        seen.append(run(psql_cmd(PROGRESS_SQL)))
        return len(seen) >= quiet_polls and len(set(seen[-quiet_polls:])) == 1

    wait(quiet, "serve.agg_1m still changing", sleep, timeout_s, step_s)


def read_shift(run: Run) -> float:
    lines = []
    for partition in range(6):
        out = run(
            kafka_cmd(
                "kafka-console-consumer.sh",
                "--topic",
                "trades",
                "--partition",
                str(partition),
                "--offset",
                "earliest",
                "--max-messages",
                "1",
                "--timeout-ms",
                "10000",
            )
        )
        lines += [line for line in out.splitlines() if line.startswith("{")]
    return replay_shift(lines)


def latency_p99(run: Run, shift_s: float) -> tuple[float | None, int]:
    rows = [(float(a), float(b)) for a, b in csv.reader(run(psql_cmd(LATENCY_SQL)).splitlines())]
    values = latencies(rows, shift_s)
    return p99(values), len(values)


def start_replay(file: Path, holds: dict[str, float]) -> subprocess.Popen:
    return subprocess.Popen(replay_cmd(file, holds), cwd=ROOT)


def settle(run: Run, trades: list[Trade]) -> tuple[Report, datetime]:
    wait_drained(run)
    until = closed_until(trades)
    return verify(run, trades, until), until


def finish(run: Run, trades: list[Trade], with_spark: bool = True) -> int:
    report, until = settle(run, trades)
    windows = len(oracle_from_trades(trades, until))
    conflicts = float(run(psql_cmd(CONFLICT_SQL)))
    print(
        f"python oracle until={until.isoformat()} windows={windows} serve_version_conflict={conflicts:g} {report.summary()}"
    )
    if not windows:
        print("FAIL: the oracle has 0 windows, so a zero-difference report proves nothing")
    for name in ("duplicates", "short", "missing", "mismatched", "extra"):
        for product, start in getattr(report, name)[:5]:
            print(f"  {name} {product} {start.isoformat()}")
    spark = spark_exits(trades, until) if with_spark else {}
    print(f"spark oracle exits {spark}")
    return int(not report.ok or not windows or conflicts != 0 or any(spark.values()))


def slice_trades(trades: list[Trade], minutes: float, start: datetime | None = None) -> list[Trade]:
    start = start or min(t.time for t in trades)
    end = start + timedelta(minutes=minutes)
    return [t for t in trades if start <= t.time < end]


def write_slice(file: Path, minutes: float, start: datetime | None = None) -> Path:
    where = f"from{start:%Y%m%dT%H%M%SZ}" if start else "first"
    out = file.with_name(f"{file.name.removesuffix('.jsonl.gz')}-{where}{minutes:g}m.jsonl.gz")
    with gzip.open(out, "wt") as f:
        f.writelines(serialize_trade(t) + "\n" for t in slice_trades(read_capture(file), minutes, start))
    return out


def span_s(trades: list[Trade]) -> float:
    return (max(t.time for t in trades) - min(t.time for t in trades)).total_seconds()


def cmd_chaos(args: argparse.Namespace) -> int:
    trades = read_capture(args.file)
    schedule = kill_schedule(args.seed, args.n, args.min_gap, args.max_gap)
    if sum(k.delay_s for k in schedule) > 0.8 * span_s(trades):
        print(
            f"capture spans {span_s(trades):.0f}s, kill delays need {sum(k.delay_s for k in schedule):.0f}s: use a longer capture or smaller gaps"
        )
        return 2
    with httpx.Client(base_url=FLINK_URL, timeout=10) as client:
        reset(sh, client)
        replay = start_replay(args.file, {})
        log = args.log or ROOT / f"docs/evidence/M3.1/chaos-{datetime.now(UTC):%Y%m%dT%H%M%SZ}.jsonl"
        done = run_chaos(sh, client, schedule, log, stop=lambda: replay.poll() is not None)
        replay.wait()
    print(f"kills done={done} of {args.n}, log {log}")
    return int(finish(sh, trades) or replay.returncode or done < args.n)


def cmd_latency(args: argparse.Namespace) -> int:
    with httpx.Client(base_url=FLINK_URL, timeout=10) as client:
        for interval in args.intervals:
            reset(sh, client, interval_ms=interval)
            if start_replay(args.file, {}).wait():
                return 1
            wait_drained(sh)
            value, n = latency_p99(sh, read_shift(sh))
            line = {"interval_ms": interval, "p99_s": value, "windows": n, "capture": args.file.name}
            print(json.dumps(line))
            with args.out.open("a") as f:
                f.write(json.dumps(line) + "\n")
            if not n:
                return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="chaos")
    modes = parser.add_subparsers(dest="mode", required=True)
    reset_args = modes.add_parser("reset")
    reset_args.add_argument("--interval-ms", type=int)
    replay_args = modes.add_parser("replay")
    chaos_args = modes.add_parser("chaos")
    verify_args = modes.add_parser("verify")
    latency_args = modes.add_parser("latency")
    slice_args = modes.add_parser("slice")
    slice_args.add_argument("--minutes", type=float, required=True)
    slice_args.add_argument(
        "--start", type=datetime.fromisoformat, help="event-time start, ISO 8601 with zone; default the first trade"
    )
    for p in (replay_args, chaos_args, verify_args, latency_args, slice_args):
        p.add_argument("file", type=Path)
    chaos_args.add_argument("--n", type=int, default=20)
    chaos_args.add_argument("--seed", type=int, default=1)
    chaos_args.add_argument("--min-gap", type=float, default=20.0)
    chaos_args.add_argument("--max-gap", type=float, default=60.0)
    chaos_args.add_argument("--log", type=Path)
    verify_args.add_argument("--no-spark", action="store_true")
    latency_args.add_argument("--intervals", type=int, nargs="+", default=[5000, 10000, 30000, 60000])
    latency_args.add_argument("--out", type=Path, default=ROOT / "docs/evidence/M3.1/latency.jsonl")
    args = parser.parse_args(argv)
    if args.mode == "reset":
        with httpx.Client(base_url=FLINK_URL, timeout=10) as client:
            reset(sh, client, args.interval_ms)
        return 0
    if args.mode == "slice":
        print(write_slice(args.file, args.minutes, args.start))
        return 0
    if args.mode == "replay":
        return start_replay(args.file, {}).wait()
    if args.mode == "verify":
        return finish(sh, read_capture(args.file), with_spark=not args.no_spark)
    return cmd_chaos(args) if args.mode == "chaos" else cmd_latency(args)


if __name__ == "__main__":
    sys.exit(main())
