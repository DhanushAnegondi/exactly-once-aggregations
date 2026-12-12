# M3.1 latency curve (2026-12-12)

Freshness is `first_seen_at - window end - replay shift` for every `source = 'stream'` row in `serve.agg_1m`
(`scripts/chaos.py` `LATENCY_SQL`, `latencies`). Capture:
`data/capture/live-20261212-from20261212T103400Z40m-from20261212T103400Z15m.jsonl.gz`, the 15 min ws-only slice
10:34-10:49 UTC (8,851 trades, all `src=ws`), replayed at real pace. The full 40 min capture would have taken ~3 h
for four intervals, so the 15 min slice was used. Engines: Flink job via `make job`, Kafka 4, Postgres 17, one TaskManager.

Command per interval (run one at a time, TaskManager restarted before each, see "Void first run"):

    docker compose restart taskmanager
    uv run python scripts/chaos.py latency <capture> --intervals <ms> --out docs/evidence/M3.1/latency/latency.jsonl
    uv run python docs/evidence/M3.1/latency/stats.py
    uv run --with matplotlib python docs/evidence/M3.1/latency/plot.py

`stats.py` reads, from the same job before the next reset wipes it, the job's own checkpoint interval
(`/jobs/<id>/checkpoints/config`), checkpoint p99 and counts, exception history, and freshness p50/p99 per window
(`raw-<ms>.csv`). `stats.jsonl` is its output; `latency.jsonl` is the harness's own line; `latency.png` the curve.

## Result

Prediction (design.md section 5): p99 ~ 14 + 0.99 x interval.

| interval | windows | p50 s | p99 s | predicted p99 s | p99 < 45 s | checkpoint p99 ms | ckpt ok / failed | exceptions |
|---|---|---|---|---|---|---|---|---|
| 5 s | 81 | 11.8 | 16.9 | 19.0 | PASS | 284 | 211 / 1 | 0 |
| 10 s | 81 | 11.0 | 21.0 | 23.9 | PASS | 180 | 106 / 1 | 0 |
| 30 s | 81 | 30.7 | 30.8 | 43.7 | PASS | 184 | 36 / 1 | 0 |
| 60 s | 81 | 60.4 | 61.3 | 73.4 | FAIL | 264 | 18 / 1 | 0 |

- Every measured p99 is under the prediction (by 2 to 13 s). The 45 s SLO holds at 5, 10 and 30 s and fails at
  60 s, as the design predicted. 30 s stays the default.
- At 30 s and 60 s, p50 and p99 are nearly equal (spread 0.1 s and 0.9 s). Windows end every 60 s, a whole
  multiple of the interval, so every window meets the next checkpoint at the same phase. One run is one draw of
  that phase, not the 0-to-interval range the formula covers. A different job start could put 30 s p99 near the
  design's 44 s bound. That is 1 s inside the SLO, so 30.8 s is not a 14 s margin.
- At 5 s and 10 s the checkpoint wait is small, and the spread comes from the watermark terms (2 s bound, up to
  10 s idleness on the sparse products).
- Checkpoint duration p99 is 180-284 ms at every interval, well under the ~2 s the formula allows.
- Each job shows 1 failed checkpoint (counts from REST). The cause was not read; see Open.

## Void first run (harness fix dbaae91)

The first 5 s run wrote `{"interval_ms": 5000, "p99_s": null, "windows": 0}` (line 1 of `latency.jsonl`, kept) and
exited 0. The TaskManager had died at 15:13:44 with `java.lang.OutOfMemoryError: Metaspace` right after the job was
deployed (`docker compose logs taskmanager`, exit 239). That TaskManager had been up through many earlier job
submissions. The job then sat in RESTARTING with `NoResourceAvailableException` (16 entries in
`/jobs/<id>/exceptions`), so nothing reached `serve.agg_1m`. Fix: `cmd_latency` now returns 1 for an interval
with 0 windows. Test
`test_latency_command_fails_and_stops_when_an_interval_serves_no_windows_as_a_metaspace_dead_taskmanager_left_it`
was RED (`assert 0 == 1`, `zero-windows-red.txt`), then GREEN (57 passed, `zero-windows-green.txt`). The rerun
restarted the TaskManager before each interval.

## Limits

- One run per interval, 81 windows each. p99 of 81 values is the maximum.
- The replay shift is the minimum over the first record of each partition (`read_shift`). It can over-estimate by
  up to one 0.25 s ingest batch, which makes latency read up to 0.25 s low.
- Replay, not live ingest: the websocket's own arrival lag (< 0.2 s measured, design section 2) is not included.
