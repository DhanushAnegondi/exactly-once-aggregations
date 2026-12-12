**M3.1 chaos x20 and failure tests T6-T10 (run `2026-12-12-M3.1-chaos`, pipeline-maintainer)**

Engine output only. Each number names its command and the file in this folder that holds it; full logs are in
`logs/M3.1-chaos/` (git-ignored). Every command runs from the repo root. SQL ran through
`docker compose exec -T postgres psql -U streamagg -d streamagg` (L-004).

**Capture.** The live capture `data/capture/trades-20261212T103301Z.jsonl.gz` was copied to
`data/capture/live-20261212.jsonl.gz` after `docker compose --profile app stop ingest serve watch` (exit 0).
`gzip -t` exit 0, 113,788 trades. The last non-websocket trade has event time 10:33:01.7 and arrived 10:33:31.9.
`chaos.py slice` could only cut from the first trade, so it gained `--start` (test first: `slice-red.txt`, 1 failed
on the assertion; `slice-green.txt`, 48 passed; commit `72a8afd`). The replay capture is
`uv run python scripts/chaos.py slice --minutes 40 --start 2026-12-12T10:34:00Z data/capture/live-20261212.jsonl.gz`
(exit 0), giving `data/capture/live-20261212-from20261212T103400Z40m.jsonl.gz`. It holds 28,332 trades, 10:34:00.03 to
11:13:59.85, all `src=ws`. Ids are contiguous per product: BTC 22,188, ETH 2,477, SOL 1,649, XRP 1,057, LTC 873, DOGE 88.

**Runs**

| Run | Command | Exit | Raw |
|---|---|---|---|
| A, chaos x20 | `uv run python scripts/chaos.py chaos <slice> --n 20 --seed 1 --log docs/evidence/M3.1/chaos/chaos-x20-seed1.jsonl` | 0 | `chaos-x20-seed1.jsonl`, `chaos-x20-summary.txt`, `chaos-x20-agg-fold.txt` |
| B, T8 + T9 | `t8_t9_driver.py`: reset, replay `<slice>`, 40 kills alternating taskmanager and serve, `chaos.finish` | 0 | `t8-t9-tm20-serve20-seed2.jsonl`, `t8-t9-summary.txt`, `t8-t9-agg-fold.txt` |
| T10 | `docker compose --profile app run --rm --no-deps serve` while serve of run A ran | 0 | `t10-second-serve.txt` |
| C, T6 + T7 | `bash docs/evidence/M3.1/chaos/t6_t7_live.sh` (ran with its shebang line, since removed): reset, live ingest, 5 x SIGKILL ingest (30 s down), kafka killed for 60 s | 0 | `t6-t7-injections.txt`, `t6-t7-ingest-events.txt` |
| C verify | `uv run python scripts/chaos.py verify data/capture/t6-t7-live-merged.jsonl.gz` (the 7 capture files of run C, concatenated) | 0 | `t6-t7-verify-summary.txt` |
| C sources | `uv run python scripts/kafka_src_count.py 2026-12-12T00:00:00 2026-12-13T00:00:00` | 0 | `t6-t7-kafka-src-count.txt` |
| C REST | `uv run python scripts/rest_oracle.py --start 2026-12-12T13:08:00Z --end 2026-12-12T13:20:00Z` | 0 | `t6-t7-rest-oracle.txt` |
| C dq | `DQ_CHECKS_DIR=dq/checks uv run python -m dqkit run` with `.env` sourced | 0 | `t6-t7-dq.txt` |
| fold | `uv run python docs/evidence/M3.1/chaos/agg_fold.py <serve.agg_1m csv> <ops.consumer_offset next_offset>` | 0, 0 | `*-agg-fold.txt` |

Run B driver: `t8_t9_driver.py` holds the code that ran inline at 12:15 UTC as `uv run python -c` (rerun it as
`uv run python docs/evidence/M3.1/chaos/t8_t9_driver.py`). It builds 40 kills, taskmanager and serve alternating,
gaps `random.Random(2).uniform(15, 25)` (sum 809 s), then calls `chaos.reset`, `chaos.start_replay`,
`chaos.run_chaos` (stops if the replay ends) and `chaos.finish`.

`agg_fold.py` reads `agg_1m` from offset 0 (`read_committed`), keeps the highest `trade_count` per window and
compares it with every `serve.agg_1m` row; the offset matches when `next_offset` = last data offset + 1. Negative
controls (in `chaos-x20-agg-fold.txt`): `next_offset` one short exits 1; one `trade_count` raised by 1 exits 1.

**Results against the design**

| Item | Design expectation | Observed | Result |
|---|---|---|---|
| Chaos x20 (run A) | 20 kills, 0 dup, 0 missing, conflict 0, Spark exit 0, oracle windows > 0 | kills 20 of 20 (7 taskmanager, 7 kafka, 6 serve); 228 windows; duplicates 0, short 0, missing 0, mismatched 0, extra 0; `serve_version_conflict` 0; Spark 228 batch = 228 stream, 0 diffs, exit 0; 28,332 rows, 0 duplicate keys | PASS |
| Recovery in run A | taskmanager < 2 min | taskmanager 31.2 to 56.5 s (median 51.3); kafka 15.6 to 21.3 s; serve 1.2 to 1.5 s | PASS |
| T6 ingest crash x5 (run C, live) | ids contiguous, `src='rest'` > 0, no id twice | 12,671 trades in `trades`, 12,671 distinct, max - min + 1 = n for all 6 products; rest 5,126 (BTC 3,999), ws 7,545; 33 fills logged; oracle 79 windows, 0 on every kind; REST 67 = 67 rows, 0 differ, 0 gaps; dqkit 7 checks 0 rows | PASS |
| T7 broker down 60 s (run C, live) | Flink restores, ingest restarts and fills, 0 dup, 0 missing | kafka down 13:16:07.5 to 13:17:07.9; Flink exception 13:17:10.45, RUNNING 13:17:15.46, `restored` 1; ingest exited on a delivery failure, compose restarted it, it filled 1,222 trades at 13:17:30; same oracle, REST and dq results as T6 | PASS |
| T8 taskmanager x20 (run B) | restart < 2 min each, 0 dup, 0 missing | 20 of 20 recovered, 21.2 to 56.4 s (median 46.3), measured kill to RUNNING plus a new completed checkpoint; REST `restored` 20; 228 windows, 0 on every kind; Spark exit 0 | PASS |
| T9 serve x20 (run B) | `serve.agg_1m` equals the fold of `agg_1m`; offsets match | 20 of 20 recovered, 1.2 to 1.6 s; 228 `agg_1m` records fold to 228 windows = 228 served rows, 0 differ; `next_offset` 266 = last data offset 265 + 1; conflict 0 | PASS |
| T10 second serve | exits non-zero on the advisory lock | log `another serve holds the lock; exiting`, `serve ended: skipped`, exit 0; the running serve stayed up | FAIL |

T10 cause, read from source: `src/streamagg/serve.py` `run` returns `"skipped"` when `pg_try_advisory_lock` is false
and `main` then calls `sys.exit(0)`. The lock fences the second serve; only its exit code differs from design
section 10. Not rerun, because the exit code comes straight from the code path. This is a source defect for the
serve builder; it is not in this stage's paths.

**Known limits**

- Kafka kills in run A restart at once; only run C holds the broker down for 60 s.
- Run C verify uses the captures as the oracle. The Kafka count (n = distinct = id span) and the REST oracle
  confirm it independently.
- Recovery is measured by the harness from the kill to a new completed checkpoint, so it includes up to one 30 s
  checkpoint interval. Flink `/exceptions` held 7 entries in run A and 16 in run B for 7 and 20 restores
  (inferred: the history merges or caps entries).
- In run C one restart was not injected: at 13:13:44 a REST fill for ETH returned fewer than 28 ids, ingest exited
  (`IngestError`), compose restarted it, and the fill completed at 13:14:11.
