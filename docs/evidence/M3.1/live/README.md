# M3.1 live run evidence and the Spark correction of 2026-12-12

Run `2026-12-12-M3.1-live`, pipeline-maintainer. Engine output only. Every number below names its command and the
file that holds the raw output (all in this folder unless it says `logs/`, which is git-ignored).
SQL ran through `docker compose exec -T postgres psql -U streamagg -d streamagg` (L-004).

## Result

| Check (design expectation) | Measured | Verdict |
|---|---|---|
| Freshness p99 < 45 s (design s2) | p99 41.5 s, p50 11.3 s, max 41.5 s, 0 of 228 windows >= 45 s | PASS |
| `serve_version_conflict` = 0 (design s6) | 0 metric rows (serve writes one only when a batch has conflicts, `src/streamagg/serve.py:90`) | PASS |
| `stuck_records` 0 except the 90 s hold (design s11) | 14 non-zero runs, longest 37.2 s; no `stuck_records` alert | PASS |
| dq checks pass | before apply exit 1 (`trade_id_gap` 5 rows, the outage); after apply exit 0, all 7 checks 0 rows | PASS (after apply) |
| After apply, dry-run correction diffs = 0 (design s4 hop 4) | `diffs=0`, `windows_batch=878 windows_stream=878`, exit 0 | PASS |
| REST oracle exit 0 over the corrected range | 08:24-11:05: exit 0, 931 REST rows = 931 serve rows, 0 only-in-REST, 0 only-in-serve, 0 differing, 0 gaps; control 09:00-10:20 now exit 0 (was exit 1, 372 only in REST) | PASS |
| Rerun apply is a no-op (design s7.5) | same `run_id`, `applied=False`, exit 0; `ops.recon_*` and 878 scope rows byte-identical (incl. `updated_at`) | PASS |
| Bug kinds (`stream_ahead`, `value_mismatch`, `extra_in_stream`) | 0 | PASS |

## 1. Live run snapshot (before any write), 2026-12-12 11:14:26 UTC

Run window: Flink job `9ed54f74b34583265eb1f1b77266393a` RUNNING since 10:27:08 UTC, restored from savepoint 28
(`flink-jobs-overview.json`, `flink-checkpoints.json`); ingest live since 10:33; `ops.metric` samples
10:32:53 to 11:14:26 (41.5 min). Command for every SQL number in this section: `snapshot.sql` -> `snapshot-before.txt`.

`serve.agg_1m` rows per product (all `source='stream'`, windows 08:23 to 11:12):
BTC 55, DOGE 44, ETH 170, LTC 55, SOL 55, XRP 65. ETH is complete because its REST refill landed before the
window watermark moved (M3.2 report); the others are short for 08:26-10:21.

`ops.alert` history (fired / resolved, by name): `serve_lag_s` page 1/1 (10:32:54, 7,733 s at stack start, resolved
10:33:07); `freshness_s` warn 7/7 (6 at start 10:32:54 and one at 10:44:12, 189.9 s > 180 s, resolved 10:44:51);
`late_trades_10m` warn 1/1 (10:33:20, 3,720; resolved 10:39:16). No `stuck_records`, `watermark_lag_s`,
`checkpoint_*`, `serve_version_conflict` or `dq` alert. Nothing firing at snapshot time.

`ops.metric` over the live run:

| Metric | Samples | Min | p50 | p99 | Max |
|---|---|---|---|---|---|
| `watermark_lag_s` | 163 | 12.6 | 21.6 | 27.1 | 29.5 |
| `serve_lag_s` | 193 | 0 | 0 | 13.4 | 7,733.5 (stack start, before serve caught up) |
| `stuck_records` | 193 | 0 | 0 | 1,043.6 | 4,431 |
| `late_trades_10m` | 193 | 0 | 0 | 63,045 | 63,045 |
| `checkpoint_duration_p99_ms` | 193 | 32 | 999 | 4,261 | 4,261 |
| `checkpoint_failures_5m` | 193 | 0 | 0 | 0 | 0 |

Freshness, definition: `first_seen_at - (window_start + 1 min)` per `serve.agg_1m` row, the design s5 measure
(`first_seen_at` is set on the first write and never updated, `docs/interfaces.md` write rules). Scope:
`window_start >= 10:34`, the first full minute after the ingest restart, so no row first written by the outage
refill counts. 228 windows: min 10.9 s, p50 11.3 s, p99 41.5 s, max 41.5 s, 0 >= 45 s; every product has the same
distribution (serve writes all products of a checkpoint in one batch).

Flink REST (`flink-checkpoints.json`, `flink-exceptions.json`): 94 completed, 1 failed, 0 in progress; end-to-end
duration p50 70 ms, p99 4,261 ms, max 4,261 ms; latest completed 122. `/exceptions`: 0 entries. The one failed
checkpoint is the trigger at 10:27:10, 2 s after submit, before the tasks ran ("Not all required tasks are currently
running", `flink-jm-log-live-job.txt`, from `docker compose logs jobmanager`); no FAILED or RESTARTING transition.

Kafka end offsets (`kafka-get-offsets.sh --time -1`, `kafka-offsets-before.txt`, start offsets all 0):
`trades` 85,640 / 14,246 / 9,387 / 6,477 / 533 / 5,086 (partitions 0-5); `trades_late` 63,048; `agg_1m` 5,900.
End offsets count transaction markers: `trades_late` holds 63,045 data records (`trades-late-count.txt`, console
consumer `read_committed`: 63,045 records, 63,045 distinct ids, latest event 10:21:59.96).

dqkit (`DQ_CHECKS_DIR=dq/checks uv run python -m dqkit run`, `dq-before.txt`): exit 1. `trade_id_gap` 5 rows, one
per short product, each at the first served window after the outage hole; the other 6 checks 0 rows.

## 2. Spark correction of day 2026-12-12

Cutoff (`cutoff.txt`): window watermark from Flink REST vertex `c94ff342...` (`TumblingEventTimeWindows ...`)
`/watermarks` = 1797074120871 = 11:15:20.871 at 11:15:35; cutoff 11:05:00Z (watermark minus 10 min, floored);
scope = windows of 2026-12-12 ending by 10:55. `spark_oracle.py` skips its own watermark gate when `--cutoff` is
given (`src/streamagg/spark_oracle.py:315`), so this read is the gate.

Command, each run: `docker compose --profile batch run --rm spark /opt/streamagg/src/streamagg/spark_oracle.py
--day 2026-12-12 --cutoff 2026-12-12T11:05:00Z [--apply]`. Full logs in `logs/M3.1-live/`; result lines in:

| Run | File | Exit | Trades read (rows = keys, dup 0, rejected 0) | windows batch / stream | Diffs | Result |
|---|---|---|---|---|---|---|
| (a) dry run | `spark-dry1.txt` | 1 | 111,675 | 878 / 337 | 545: `missing_in_stream` 541, `stream_behind` 4 | as expected |
| (b) apply | `spark-apply1.txt` | 0 | 112,736 | 878 / 337 | 545, same kinds | `run_id=2026-12-12-e5c992743342703f applied=True` |
| (c) dry rerun | `spark-dry2.txt` | 0 | 113,329 | 878 / 878 | 0 | stream = batch |
| (d) apply rerun | `spark-apply2.txt` | 0 | 113,659 | 878 / 878 | 0 | same `run_id`, `applied=False` |

Trades read grows between runs because the scan reads `trades` to its end offsets at start, then filters to the
scope; the scope rows do not change (same `run_id`).

Diffs by product (a): BTC 116 (08:26-10:21), LTC 116, SOL 116, XRP 106 (08:26-10:11), DOGE 91 (08:27-10:21),
ETH 0. `stream_behind` only at 08:26 for BTC, LTC, SOL, XRP: the windows the stream had partly fired before ingest
went down. 0 bug kinds.

`ops.recon_run` and `ops.recon_diff` after (b) (`recon.sql` -> `recon-after-apply1.txt`): 1 run, `windows_batch`
878, `windows_stream` 337, `corrected` 545, `bugs` 0, end offsets `trades` 87,968 / 14,842 / 9,636 / 6,599 / 552 /
5,157; diff rows `missing_in_stream` 541, `stream_behind` 4. `serve.agg_1m` in scope: 545 `batch` + 333 `stream`
= 878. One `restatement` warn alert, no `recon_bug`. After (d) the same query output is identical
(`recon-after-apply2.txt`), and the 878 scope rows equal the post-(b) dump byte for byte, `updated_at` included
(`noop-compare.txt`).

Restatement diff per hour, built from the evidence copy taken before (b) (`serve-agg_1m-before.csv`) and the dump
after it (`serve-agg_1m-after-apply1.csv`) by `uv run python interval_diff.py <before> <after> "2026-12-12
10:55:00+00"` (`interval-diff.txt`; changed (hour, product) pairs only):

| Hour | Product | Rows before | Rows after | Trades before | Trades after | Delta | Notional delta (USD) |
|---|---|---|---|---|---|---|---|
| 08 | BTC | 4 | 37 | 1,227 | 12,580 | 11,353 | 2,195,519.59 |
| 08 | DOGE | 3 | 32 | 6 | 92 | 86 | 13,961.86 |
| 08 | LTC | 4 | 37 | 88 | 1,057 | 969 | 99,425.42 |
| 08 | SOL | 4 | 37 | 151 | 1,546 | 1,395 | 454,696.67 |
| 08 | XRP | 4 | 37 | 54 | 937 | 883 | 314,968.99 |
| 09 | BTC | 0 | 60 | 0 | 30,229 | 30,229 | 10,168,793.76 |
| 09 | DOGE | 0 | 46 | 0 | 171 | 171 | 64,932.93 |
| 09 | LTC | 0 | 60 | 0 | 1,749 | 1,749 | 427,331.96 |
| 09 | SOL | 0 | 60 | 0 | 3,166 | 3,166 | 1,505,318.60 |
| 09 | XRP | 0 | 60 | 0 | 2,516 | 2,516 | 1,547,040.05 |
| 10 | BTC | 33 | 55 | 15,251 | 23,670 | 8,419 | 1,537,066.71 |
| 10 | DOGE | 24 | 40 | 76 | 134 | 58 | 17,457.51 |
| 10 | LTC | 33 | 55 | 741 | 1,396 | 655 | 80,957.55 |
| 10 | SOL | 33 | 55 | 1,407 | 2,482 | 1,075 | 450,505.27 |
| 10 | XRP | 43 | 55 | 1,308 | 1,629 | 321 | 78,692.84 |

Reconciliation: the trade deltas sum to 63,045 and per product equal the `trades_late` record counts exactly
(BTC 50,001, DOGE 315, LTC 3,373, SOL 5,636, XRP 3,720; `trades-late-count.txt`). Every late trade is now in
`serve.agg_1m`, none twice. Notional deltas are rounded here; exact values in `interval-diff.txt`.

dqkit after (b) (`dq-after.txt`): exit 0, all 7 checks 0 rows.

## 3. Independent confirmation

Source counts (`uv run python scripts/kafka_src_count.py 2026-12-12T08:24:00 2026-12-12T11:05:00`,
`src-0824-1105Z.txt`, exit 0): BTC rest 54,969 / ws 17,249; ETH 9,722 / 1,846; SOL 6,179 / 1,372; XRP 4,447 / 856;
LTC 3,663 / 795; DOGE 355 / 62. Per product n = distinct = last id - first id + 1 (BTC 72,218, ETH 11,568, SOL
7,551, XRP 5,303, LTC 4,458, DOGE 417): contiguous, no id twice. The restated rows came from REST-refilled trades.
First records of every partition are at 08:23:39-08:23:53 (`trades-first-record.txt`), so 08:24 is the first full
minute.

REST oracle (`scripts/rest_oracle.py`, no `streamagg` imports; Coinbase `GET /products/{id}/trades`):

| Range (UTC) | Command | Exit | REST rows | serve rows | Only REST / only serve / differing / gaps | File |
|---|---|---|---|---|---|---|
| 08:24-11:05 (corrected range to the cutoff) | `uv run python scripts/rest_oracle.py --start 2026-12-12T08:24:00Z --end 2026-12-12T11:05:00Z` | 0 | 931 | 931 | 0 / 0 / 0 / 0 | `rest-oracle-0824-1105Z.txt` |
| 09:00-10:20, M3.2 negative control | `... --start 2026-12-12T09:00:00Z --end 2026-12-12T10:20:00Z` | 0 (M3.2: 1, 372 only in REST) | 460 | 460 | 0 / 0 / 0 / 0 | `rest-oracle-0900-1020Z-control-after.txt` |

The REST trade counts and id spans per product equal the Kafka counts above exactly (BTC 72,218, ids
1183442272..1183514489). Windows 10:55-11:05 are past the Spark scope and are stream rows; they match REST too.

After the correction (`snapshot-after.txt`, 11:20:24, same `snapshot.sql`): every product has 176 rows (DOGE 141,
it has empty minutes); freshness p99 41.6 s over 264 windows, 0 >= 45 s; `stuck_records` longest non-zero run
37.2 s; `serve_version_conflict` 0; only new alert the `restatement` warn. Flink at 11:20: 107 completed, still 1
failed, `/exceptions` 0 entries. `serve_lag_s` p99 rose from 13.4 s to 40.1 s over the Spark runs (3 non-zero samples after 11:14:26, max 41.2 s,
under the 120 s page; no alert). Stack left running: ingest, serve, watch, jobmanager, taskmanager,
kafka, postgres up.

## Containment and consumers
The brief kept the stack running; the correction restates in place by design (s13: fail open, no irreversible
sink, the demo owner is the only reader). Readers of the restated interval: `serve.agg_1h`/`agg_1d` views, dqkit,
the M3.2 oracle. Evidence copy kept before the write (`serve-agg_1m-before.csv`); the old values are also in
`ops.recon_diff.stream_row`.
