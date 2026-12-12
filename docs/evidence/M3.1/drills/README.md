# M3.1 drills (T1-T5), stage 3 of 4

Run on 2026-12-12 by pipeline-maintainer, run_id 2026-12-12-M3.1-drills. Local dev stack only: no external reader
or sink reads these topics or tables. Before the first reset, the run C state of `serve.agg_1m` (79 rows) was copied
to `logs/M3.1-drills/pre-reset-serve-agg_1m.csv` (git-ignored).

Capture: `data/capture/live-20261212-from20261212T103400Z40m-from20261212T103400Z15m.jsonl.gz`, a 15-minute slice
(10:34-10:49 UTC, 8,851 trades, all `src=ws`) of the chaos stage's 40-minute replay, cut with
`chaos.py slice --minutes 15 --start 2026-12-12T10:34:00+00:00`. Full logs: `logs/M3.1-drills/` (git-ignored).

| Drill | Design expectation (design.md s10) | Verdict line (verbatim) | Result |
|---|---|---|---|
| T1 run 1 | active products keep firing; watermark lag < 60 s; held products re-fire | `FAIL idle_partition: watermark_advance_ms=0 watermark_lag_s=14.4,84.6 windows 0->4 duplicates=0 short=0 missing=0 mismatched=0 extra=0` (exit 1) | void: harness read a stale watermark (below) |
| T1 rerun | same | `PASS idle_partition: watermark_advance_ms=76839 watermark_lag_s=12.4,8.8 windows 0->4 duplicates=0 short=0 missing=0 mismatched=0 extra=0` (exit 0) | PASS |
| T2 run 1 | job on standby; epoch bumped; old TM logs `ProducerFencedException`; 0 dup, 0 missing | none: `AttributeError: 'NoneType' object has no attribute 'jid'` (exit 1) | void: harness recreated the jobmanager (below) |
| T2 rerun | same | `FAIL zombie_taskmanager: epochs {} -> {} fenced_log_lines=0 duplicates=0 short=0 missing=0 mismatched=0 extra=0` (exit 1) | FAIL: epoch and fencing not shown; 0 dup, 0 missing |
| T3 60000, T3 900000 | 60 s: missing only inside the pending-txn range; 900 s: 0 missing | not run | OPEN |
| T4 1200, T4 300 | 20 min: held trades in `trades_late`, correction, `--check` exit 0; 5 min: re-fires only | not run | OPEN |
| T5 | uids restore state; removing `sink-trades-late` fails until `--allowNonRestoredState`; conflicts 0 | not run | OPEN |
| T2 stage A (fixed harness) | job on standby; epoch bumped; old TM logs `ProducerFencedException`; 0 dup, 0 missing | `PASS zombie_taskmanager: epochs {'streamagg-agg1m-0-221': 0, ... '-0-217': 4} -> {'-0-221': 1, ... '-0-217': 5} fenced_log_lines=0 duplicates=0 short=0 missing=0 mismatched=0 extra=0` (exit 0) | FAIL vs design: 3 of 4 items met, no `ProducerFencedException` (below) |
| T3 60000 stage A | missing only for the recorded pending txns | `FAIL txn_timeout: void, no pending transaction caught, repeat` (exit 1) | VOID; the one rerun was not run (below) |
| T3 900000 stage A | 0 missing | `FAIL txn_timeout: void, no pending transaction caught, repeat` (exit 1) | VOID |
| T10 rerun (stage A) | second serve: `pg_try_advisory_lock` fails, exits non-zero | `WARNING:streamagg.serve:another serve holds the lock; exiting` (exit 69) | PASS |

## Stage A (run_id 2026-12-12-M3.1-drills-A)
Before the reset the live app services (ingest, serve, watch) were stopped first, then the newest live capture
`trades-20261212T164959Z.jsonl.gz` was copied to `data/capture/live2-20261212T170041Z.jsonl.gz` (10,729 lines,
`gzip -t` ok). The brief said copy, then stop; stopping first keeps a gzip still being written from being cut
mid-stream. The app image was rebuilt from ce78e2f (`docker compose build serve`, exit 0).

T10 command: `docker compose --profile app run --rm --no-deps serve` next to a running serve
(`t10-rerun.txt`). Before it, `pg_locks` showed the first serve holding advisory lock objid 745120172 (granted);
the second serve logged the line above, `serve ended: skipped`, exit 69; the first serve kept running.

T2 command: `uv run python scripts/drill.py zombie_taskmanager <15-min slice>` after `docker compose restart
taskmanager`, 17:01:23-17:27 UTC (`t2-stageA-verdict.txt`, `t2-stageA-observed.txt`). The run used drill.py with the
empty-epoch guard but before `replay.wait()` was added to that branch; the branch did not fire.
- Failover: job 63a25452 has one exception, `TimeoutException: Heartbeat of TaskManager with id 172.20.0.5:43065-818aee
  timed out` (taskmanager-1, paused). Attempt #1 of both tasks went RUNNING on `taskmanager-standby` at 17:03:43-46.
  Checkpoints: restored 1, completed 38, failed 3.
- Epochs: all 5 newest agg sink ids went up by exactly 1 (0->1, 1->2, 2->3, 3->4, 4->5).
- Oracle: 0 in every diff kind.
- Not met: 0 `ProducerFencedException` lines in the old TM log since the pause. Root cause, from its log: on unpause at
  17:04:24 the old TM's own JobManager heartbeat had timed out, so it logged `Close JobManager connection` and
  `Triggering cancellation` for its tasks before its producers sent anything. Flink's heartbeat fencing stopped
  the zombie first, so Kafka never had to fence it. The fence is shown by the epoch bump, not by the zombie's log.
  The design item stays unmet. Getting the zombie to write (for example by pausing for less than the TM-side
  JobManager heartbeat timeout) is a design decision for the owner and was not tried.
- Harness gap: `drill.py` `zombie_taskmanager` `ok` does not use `fenced`, so the verdict line says PASS even when
  the design's fencing-log item is missed. Not changed in this stage.
- `taskmanager-standby` was stopped after the run.

`taskmanager-standby` was found `Exited (239)` from the earlier stage (L-013 Metaspace OOM).

| Test | RED | GREEN |
|---|---|---|
| `test_zombie_taskmanager_fails_before_the_pause_when_the_first_epoch_read_finds_no_agg_sink_id` (gate L5) | 1 failed: got `FAIL zombie_taskmanager: epochs {} -> {} ...` and the pause ran (`empty-epochs-red.txt`) | 58 passed (`empty-epochs-green.txt`) |

## T1 observed numbers (rerun)
- Re-fires from `agg_1m` (`agg_fires.py`, exit 0, `t1-rerun-agg-fires.txt`): held DOGE 23 fires on 11 windows (12 re-fires),
  held LTC 277 fires on 14 windows (263 re-fires); active BTC, ETH, SOL, XRP 14 fires on 14 windows each (0 re-fires).
- The watermark lag is measured against the replay position, from when `docker compose run` was launched, so container
  start-up time is counted as lag. The real lag is lower than the 12.4 s and 8.8 s shown.
- The replay holds DOGE and LTC for the whole run (`--hold` shifts every trade by 180 s). The design instead stops
  them for 3 min and then runs all products. In the replay every held window fires late, once per trade.

## T1 run 1: why it was void
`watermark_ms` returned the same value at 40 s and 110 s. `serve.agg_1m` showed the 10:34 windows first seen at
13:40:17, so the watermark had passed 10:35 before the second read. Flink REST serves the metric store and starts an
asynchronous refresh; `reset` stops `watch`, so no other reader refreshes the store between drill reads (inferred from
the observation; Flink source not re-read). Fix: one priming read, wait 3 s, then read (commit 7345cfa).

## T2: what was seen
- Run 1: `compose --profile drill up -d taskmanager-standby` recreated an out-of-date `jobmanager` (created
  14:23:23, `/jobs/overview` = `{"jobs":[]}`), so the job disappeared. The orphaned replay container was stopped by name.
  Fix: `--no-deps` (commit 10d973d).
- Rerun: Flink exceptions show 1 entry, `TimeoutException: The heartbeat of TaskManager with id 172.20.0.5:45385-ec9535
  timed out` (172.20.0.5 = `streamagg-taskmanager-1`, the paused one). Checkpoints: restored 1, completed 56, failed 3.
  The oracle shows 0 in every diff kind.
- Epochs `{}`: `parse_epochs` split on whitespace, and Kafka 4 leaves `TopicPartitions` empty, so every row was dropped
  (fixed in commit d3d328f).
- `txn_epochs` described each of the 471 remembered `streamagg*` ids in a separate JVM. The "before" pass took about
  19 min, so the pause began after the replay ended at 14:40:56 (heartbeat timeout at 14:47:25), while no data was
  flowing. That likely explains `fenced_log_lines=0`: the zombie had nothing to write (inferred). Fixed to the 5 newest
  agg sink ids (commit 5d5f75e).
- The fenced count now reads only logs since the pause. Before, it counted 28 old lines from integration tests at 10:13
  (commit 10d973d).
- Per the brief, there was one rerun, which is used up. T2 still needs a run on the fixed harness.

## Harness tests (RED, then GREEN)
| Test | RED | GREEN |
|---|---|---|
| `test_idle_partition_fails_when_the_watermark_trails_the_replay_by_a_minute_or_more` | guard removed: 1 failed (`idle-lag-mutant-red.txt`) | 50 passed |
| `test_watermark_ms_returns_the_fresh_read_not_the_stale_one_the_async_metric_fetcher_serves_first` | 1 failed, assert 1797070000000 == 1797070070000 | 51 passed |
| `test_standby_start_never_recreates_the_jobmanager_that_runs_the_job`, `test_fenced_count_reads_only_taskmanager_logs_since_the_pause` | flag and `--since` removed: 2 failed (`standby-mutant-red.txt`) | 53 passed |
| `test_txn_epochs_describes_only_the_newest_agg_sink_ids_not_every_id_the_broker_remembers` | 1 failed, index 0 `-0-9` != `-0-300` | 54 passed |
| `test_parse_epochs_keeps_a_row_whose_last_column_is_empty_as_kafka_4_prints_it` | 1 failed, `{} == {'streamagg-agg1m-0-178': 0}` | 55 passed |

`t5_variants.py` (written, not run) adds what `drill.py savepoint_redeploy` does not cover: it restores a reordered
variant and a variant without `sink-trades-late` (first without the flag, then with `--allowNonRestoredState`) from
savepoints, then goes back to `flink_job.py`.

## T3 stage A: both runs void
Commands: `uv run python scripts/drill.py txn_timeout <15-min slice> --param 60000` (17:22-17:39 UTC) and
`--param 900000` (17:43-17:59 UTC), each after `docker compose restart taskmanager` (`t3-60000-verdict.txt`,
`t3-900000-verdict.txt`). Both printed the void line: `kafka-transactions.sh list`, read just after the kill, showed
no `streamagg-agg1m` id in Ongoing, PrepareCommit or PrepareAbort.
- Pause or kill: a kill does not end a transaction on the broker, so pausing is not what is needed to see a pending
  txn. The drill was not changed.
- Suspected cause (not verified): the agg sink writes only when a 1-minute window fires, and the kill comes 3 s or
  more after a checkpoint completes (the `watermark_ms` reads). The open txn then usually has no records yet, so the
  broker shows it `Empty`. The fix to try is timing: kill right after a window fires and before the next checkpoint.
  That is a harness change with a failing test first, and it is left for the next stage.
- The 60000 rerun the brief allows was not run. Running it would have left the job at 60000 with no calls left in the
  budget (L-009), so 900000 was run instead to put the job back.
- End state: the broker shows the newest agg sink id `streamagg-agg1m-0-228` with `TransactionTimeoutMs 900000`
  (in `t3-900000-verdict.txt`). The TaskManager log printed no `transaction.timeout.ms` line in the last 10 min.

## Stage B (run_id 2026-12-12-M3.1-drills-B)
Same 15-min slice; `docker compose restart taskmanager` before each run, no exit 239 seen (TM `running` before every
restart). Full logs: `logs/M3.1-drills-B/` (git-ignored).

| Drill | Command | Exit | Verdict line (verbatim) | Observed vs design | Result |
|---|---|---|---|---|---|
| T4 1200 | `drill.py late_burst <slice> --param 1200` | 0 | `PASS late_burst: hold_s=1200 trades_late=6 oracle_check_exit=0` | 6 late = 6 hand-derived (DOGE windows ending 10 min before the watermark, stuck at the last non-DOGE trade - 2 s); stream short 3 DOGE windows (10:34, 10:35, 10:37), `--apply` run_id 2026-12-12-1e04cf6713b8111f, then 81/81 windows, 0 diffs (`t4-1200-verdict.txt`) | PASS |
| T4 300 | same, `--param 300` | 0 | `PASS late_burst: hold_s=300 trades_late=0 oracle_check_exit=0` | 0 late, 81/81 windows, 0 diffs with no correction; the re-fire count was not read from agg_1m (`t4-300-verdict.txt`) | PASS |
| T5 drill | `drill.py savepoint_redeploy <slice>` | 0 | `PASS savepoint_redeploy: duplicates=0 short=0 missing=0 mismatched=0 extra=0 serve_version_conflict=0` | restored from `savepoint-4e70d5-...`; agg_1m 81 windows, 0 re-fires, `count_drops=0` (`t5-drill-verdict.txt`) | PASS |
| T5 variants | `t5_variants.py <slice>` | 1 | none: `CalledProcessError` from `flink stop` at t5_variants.py:104 | reordered restored from sp1, oracle 0 diffs, conflicts 0, `count_drops=0`; no-late-sink without flag FAILED `Cannot map checkpoint/savepoint state for operator 76038ec8...`; with `--allowNonRestoredState` RUNNING from `savepoint-d864fe-...`; third stop failed (`t5-variants-verdict.txt`) | FAIL (harness), design items observed |

- The day-boundary part of T4 is untested: no capture spans 00:00 UTC (captures start 2026-12-12 08:23 UTC).
- T5 variants root cause: `t5_variants.py:50-51` `settled` returns as soon as the job reports a savepoint restore,
  which is known at job start, before its tasks run; the stop 2.5 s later found the source task not running. Fix to
  test first: wait for a completed checkpoint after the restore. Not fixed or rerun in this stage (call budget).
- `count_drops` in `agg_fires.py` (a fire whose `trade_count` is not above the window's earlier max) has not been
  seen failing on a mutant.
- Live pipeline restored: reset at 30000, job 0e0cd218 RUNNING, 0 exceptions, ingest/serve/watch up with `--no-deps`,
  fresh `serve.agg_1m` row 41 s after start (`t5-variants-verdict.txt`).

## T3 rerun with an open-transaction trigger (D-011, b4650c8)

| Drill | Command | Exit | Verdict line (verbatim) | Observed vs design | Result |
|---|---|---|---|---|---|
| T3 60000 | `drill.py txn_timeout <slice> --param 60000` | 0 | `PASS txn_timeout: case=expiry pending=['streamagg-agg1m-0-4'] down_ms=180000 timeout_ms=60000 lost_outside_pending_interval=0 duplicates=0 short=0 missing=0 mismatched=0 extra=0 pending_window_ends=6 pending_range_ms=1797071700000..1797071700000 tm=unpaused` | paused when log end > LSO; pending `streamagg-agg1m-0-4` listed while paused, 6 records past the LSO, all window end 10:35 UTC; TM unpaused and rejoined (JM heartbeat timeout in TM log, no kill); 0 missing: the expired txn was aborted and replayed from the checkpoint (`t3-open-60000-verdict.txt`) | PASS |
| T3 900000 | same, `--param 900000` | 0 | `PASS txn_timeout: case=no_expiry pending=['streamagg-agg1m-0-4'] down_ms=180000 timeout_ms=900000 lost_outside_pending_interval=0 duplicates=0 short=0 missing=0 mismatched=0 extra=0 pending_window_ends=6 pending_range_ms=1797071700000..1797071700000 tm=unpaused` | same pending id and window as the 60000 run (same replay, same first post-checkpoint fire); 0 missing; job ended RUNNING with sink timeout 900000 (`t3-open-900000-verdict.txt`) | PASS |

- Harness change test-first: RED `t3-open-txn-red.txt` (4 assertion failures on the old kill path), GREEN `t3-open-txn-green.txt`.
- Live pipeline not restored: ingest/serve/watch stopped, drill job a2f1b679 left RUNNING; capture kept as `data/capture/live3-20261212T195851Z.jsonl.gz` (7,028 lines, gzip -t 0).

## R3, R5, R6 harness fixes and reruns (D-010, f3ce47a)

| Drill | Command | Exit | Verdict line (verbatim) | Observed vs design | Result |
|---|---|---|---|---|---|
| T2 | `drill.py zombie_taskmanager <slice>` | 0 | `PASS zombie_taskmanager: epochs {'streamagg-agg1m-0-242': 0, 'streamagg-agg1m-0-241': 1, 'streamagg-agg1m-0-240': 2, 'streamagg-agg1m-0-239': 3, 'streamagg-agg1m-0-238': 4} -> {'streamagg-agg1m-0-242': 1, 'streamagg-agg1m-0-241': 2, 'streamagg-agg1m-0-240': 3, 'streamagg-agg1m-0-239': 4, 'streamagg-agg1m-0-238': 5} zombie_silenced_by=self_cancel fenced_log_lines=0 duplicates=0 short=0 missing=0 mismatched=0 extra=0` | old TM: JM heartbeat timeout 20:44:28,053 then cancellation of the window/sink task and the source task 20:44:28,059-064; 0 `ProducerFencedException`; 0 diffs (`t2-r3-verdict.txt`) | PASS per D-010 |
| T5 variants | `t5_variants.py <slice>` | 0 | `PASS savepoint_variants: reordered_restored=True duplicates=0 short=0 missing=0 mismatched=0 extra=0 conflicts=0 removed_refused=True removed_allowed=True` | reordered restored from sp1; no-late-sink refused (`Cannot map ... operator 76038ec8...`, exit 31), allowed with `--allowNonRestoredState`; back to `flink_job.py` RUNNING from `savepoint-4eac80-...` (`t5-variants-r5-verdict.txt`) | PASS |

- Test-first: RED `r3-r5-r6-red.txt` (7 failed, 6 assertions on the named behaviour; the renamed log reader `old_tm_log` failed on the missing name), GREEN `r3-r5-r6-green.txt` (11 passed). R6 (`late_burst` fails on a non-zero `--apply` exit) was not rerun live; its verdict now prints `apply_exit`.
- R4 still open: all five ids rose by exactly 1, the same pattern a normal checkpoint gives; the epoch item has no control run.
- Live pipeline restored: TM restarted, reset at 30000, job 8c6aad1f RUNNING, 0 exceptions, ingest/serve/watch up with `--no-deps`, first `serve.agg_1m` row 31 s after the check started (6 rows, 6 distinct keys, newest window 21:21 UTC).
