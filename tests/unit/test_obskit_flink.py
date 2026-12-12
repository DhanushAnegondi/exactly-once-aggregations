from datetime import UTC, datetime

import httpx

from obskit.flink import (
    JobStatus,
    checkpoint_stats,
    job_status,
    late_dropped,
    watermark_lag_s,
)

NOW = datetime(2026, 12, 12, 12, 0, 0, tzinfo=UTC)
NOW_MS = int(NOW.timestamp() * 1000)
NO_WATERMARK = "-9223372036854775808"


def client(routes: dict[str, object]) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        key = request.url.raw_path.decode()
        if key not in routes:
            return httpx.Response(404, json={"errors": [key]})
        return httpx.Response(200, json=routes[key])

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://flink")


def test_job_status_is_the_most_recently_started_job() -> None:
    jobs = {
        "jobs": [
            {"jid": "old", "name": "smoke", "state": "FINISHED", "start-time": 1000},
            {"jid": "new", "name": "streamagg", "state": "RUNNING", "start-time": 2000},
        ]
    }
    assert job_status(client({"/jobs/overview": jobs})) == JobStatus(
        "new", "streamagg", "RUNNING"
    )
    assert job_status(client({"/jobs/overview": {"jobs": []}})) is None


def test_checkpoint_stats_reads_p99_size_alignment_and_failures_in_five_minutes() -> (
    None
):
    body = {
        "summary": {
            "end_to_end_duration": {"p99": 12000},
            "checkpointed_size": {"max": 2048},
            "alignment_buffered": {"max": 64},
        },
        "history": [
            {"status": "FAILED", "trigger_timestamp": NOW_MS - 4 * 60_000},
            {"status": "FAILED", "trigger_timestamp": NOW_MS - 6 * 60_000},
            {"status": "COMPLETED", "trigger_timestamp": NOW_MS - 60_000},
        ],
    }
    stats = checkpoint_stats(client({"/jobs/j1/checkpoints": body}), "j1", NOW)
    assert (
        stats.duration_p99_ms,
        stats.size_bytes,
        stats.alignment_bytes,
        stats.failed_5m,
    ) == (
        12000.0,
        2048.0,
        64.0,
        1,
    )


def test_checkpoint_stats_before_the_first_checkpoint_has_no_duration() -> None:
    body = {
        "summary": {
            "end_to_end_duration": {"p99": "NaN"},
            "checkpointed_size": {"max": 0},
            "alignment_buffered": {"max": 0},
        },
        "history": [],
    }
    stats = checkpoint_stats(client({"/jobs/j1/checkpoints": body}), "j1", NOW)
    assert (stats.duration_p99_ms, stats.failed_5m) == (None, 0)


JOB = {
    "/jobs/j1": {
        "vertices": [
            {"id": "vs", "name": "Source: trades"},
            {"id": "vw", "name": "win-agg-1m: Window"},
        ]
    }
}


def test_watermark_lag_uses_the_slowest_subtask_of_the_window_vertex() -> None:
    marks = [
        {"id": "0.currentOutputWatermark", "value": str(NOW_MS - 30_000)},
        {"id": "1.currentOutputWatermark", "value": str(NOW_MS - 90_000)},
    ]
    routes = JOB | {"/jobs/j1/vertices/vw/watermarks": marks}
    assert watermark_lag_s(client(routes), "j1", NOW) == 90.0


def test_watermark_lag_is_none_before_any_watermark_and_without_the_vertex() -> None:
    marks = [{"id": "0.currentOutputWatermark", "value": NO_WATERMARK}]
    routes = JOB | {"/jobs/j1/vertices/vw/watermarks": marks}
    assert watermark_lag_s(client(routes), "j1", NOW) is None
    other = {"/jobs/j1": {"vertices": [{"id": "vs", "name": "Source"}]}}
    assert watermark_lag_s(client(other), "j1", NOW) is None


def test_late_dropped_sums_the_counter_ids_found_on_the_window_vertex() -> None:
    listing = [
        {"id": "0.win-agg-1m.numLateRecordsDropped"},
        {"id": "0.win-agg-1m.numRecordsOut"},
    ]
    wanted = "/jobs/j1/vertices/vw/subtasks/metrics?get=0.win-agg-1m.numLateRecordsDropped&agg=sum"
    routes = JOB | {
        "/jobs/j1/vertices/vw/subtasks/metrics": listing,
        wanted: [{"id": "0.win-agg-1m.numLateRecordsDropped", "sum": 7.0}],
    }
    assert late_dropped(client(routes), "j1") == 7.0
