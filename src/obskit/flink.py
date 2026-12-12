import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import httpx

WINDOW_OPERATOR = "win-agg-1m"
NO_WATERMARK = -(2**63)
CHECKPOINT_FAILURE_WINDOW = timedelta(minutes=5)


@dataclass(frozen=True, slots=True)
class JobStatus:
    jid: str
    name: str
    state: str


@dataclass(frozen=True, slots=True)
class CheckpointStats:
    duration_p99_ms: float | None
    size_bytes: float | None
    alignment_bytes: float | None
    failed_5m: int


def _get(client: httpx.Client, path: str, **params: str) -> Any:
    response = client.get(path, params=params)
    response.raise_for_status()
    return response.json()


def _number(value: Any) -> float | None:
    number = float(value)
    return None if math.isnan(number) else number


def job_status(client: httpx.Client) -> JobStatus | None:
    jobs = _get(client, "/jobs/overview")["jobs"]
    if not jobs:
        return None
    latest = max(jobs, key=lambda job: job["start-time"])
    return JobStatus(latest["jid"], latest["name"], latest["state"])


def checkpoint_stats(client: httpx.Client, jid: str, now: datetime) -> CheckpointStats:
    body = _get(client, f"/jobs/{jid}/checkpoints")
    summary = body["summary"]
    since_ms = (now - CHECKPOINT_FAILURE_WINDOW).timestamp() * 1000
    failed = sum(
        1
        for c in body["history"]
        if c["status"] == "FAILED" and c["trigger_timestamp"] >= since_ms
    )
    return CheckpointStats(
        duration_p99_ms=_number(summary["end_to_end_duration"]["p99"]),
        size_bytes=_number(summary["checkpointed_size"]["max"]),
        alignment_bytes=_number(summary["alignment_buffered"]["max"]),
        failed_5m=failed,
    )


def _window_vertex(client: httpx.Client, jid: str) -> str | None:
    for vertex in _get(client, f"/jobs/{jid}")["vertices"]:
        if WINDOW_OPERATOR in vertex["name"]:
            return str(vertex["id"])
    return None


def watermark_lag_s(client: httpx.Client, jid: str, now: datetime) -> float | None:
    vertex = _window_vertex(client, jid)
    if vertex is None:
        return None
    marks = [
        int(m["value"])
        for m in _get(client, f"/jobs/{jid}/vertices/{vertex}/watermarks")
        if m["id"].endswith("currentOutputWatermark")
    ]
    if not marks or min(marks) == NO_WATERMARK:
        return None
    return now.timestamp() - min(marks) / 1000


def late_dropped(client: httpx.Client, jid: str) -> float | None:
    vertex = _window_vertex(client, jid)
    if vertex is None:
        return None
    path = f"/jobs/{jid}/vertices/{vertex}/subtasks/metrics"
    ids = [
        m["id"] for m in _get(client, path) if m["id"].endswith("numLateRecordsDropped")
    ]
    if not ids:
        return None
    return sum(
        float(m["sum"]) for m in _get(client, path, get=",".join(ids), agg="sum")
    )
