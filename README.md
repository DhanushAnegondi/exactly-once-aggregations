# exactly-once-aggregations: live Coinbase trades into 1-minute bars, exactly once through crashes, with a batch correction

`exactly-once-aggregations` turns live trades from the Coinbase Exchange public feed into per-product 1-minute
aggregates in Postgres: trade count, volume, notional, open, high, low and close for 6 USD products. The path is
websocket, then a transactional Python producer, then Kafka 4, then a PyFlink event-time window with a two-phase-commit
Kafka sink, then a Python consumer that writes rows and Kafka offsets in one Postgres transaction. A Spark batch job
recomputes a day from the archived `trades` topic and corrects what arrived too late for the stream.

On 2026-12-12 it showed this on real trades. Twenty forced crashes (7 TaskManager, 7 broker, 6 serve kills) during a
replay of 28,332 captured live trades left 0 duplicate and 0 missing windows out of 228, and Spark agreed 228 = 228
([chaos](docs/evidence/M3.1/chaos/README.md)). On the live day, a 2-hour ingest gap (the live services were not yet running) pushed 63,045 refilled trades
past the 10-minute lateness bound. The Spark correction restated 545 windows. Afterwards stream equalled batch (878 =
878 windows, 0 diffs), and an independent oracle built from the Coinbase REST API matched 931 of 931 minute rows, including rows filled from REST backfill
([live run](docs/evidence/M3.1/live/README.md)); the websocket-only comparison matched 121 of 121 rows over 10:34-10:55
([M3.2 report](docs/evidence/M3.2/report.md)). Live freshness, window end to row in Postgres, was p99 41.5 s against
a 45 s target. It runs on one laptop with `make up`, `make job` and the three app services (see [Run it](#run-it)).

The five drills in the plan's failure table each ended with a PASS verdict line, two of them under criteria the lead
changed after void or failed runs: T2 passes when the zombie TaskManager writes nothing, by cancelling itself or by Kafka
fencing ([D-010](ledger/decisions.md)), and T3 pauses the TaskManager only once `agg_1m` holds an open transaction
([D-011](ledger/decisions.md)). The final governor gate read the last runs' verdict lines and logs and confirmed each PASS under D-010 and D-011;
T2's epoch check did not read the running job's producers, and four re-gate findings (R4, R7, R8, R9) stay open
([drills](docs/evidence/M3.1/drills/README.md), [gate review](ledger/reviews/M3.1-gate.md), [Limits](#limits)).

It follows the DE Proving Ground spec de-05, cut down as described in [PLAN.md](PLAN.md) and in
[design.md](docs/design.md) section 12. The spec file itself is private and is not in this repository. Its targets, in
our words: p99 freshness under 45 s; recovery after a TaskManager loss under 2 minutes; 0 duplicate and 0 missing
outputs after 20 forced failures; stream equal to a batch recompute after correction, with under 0.1% daily
difference before it; and drills for an idle partition, a zombie TaskManager, a transaction timeout, a late burst and a
savepoint redeploy. Where this README and the plan differ, [Not built](#not-built) says so.

## Caveats

Read these before the numbers.

- **The chaos proof ran on a replay, not on the live feed.** Runs A and B replayed a 40-minute slice of the live
  capture (10:34 to 11:14 UTC, 28,332 trades, all received over the websocket) through `ingest replay`
  ([chaos](docs/evidence/M3.1/chaos/README.md)). Only run C (T6, T7) used live ingest: 12,671 trades.
- **The live day did not meet "under 0.1% daily difference before correction".** The ingest outage left 545 of the
  878 windows in the Spark scope short or missing until the correction ran. That is 62.1% of windows (computed here
  from the two counts). The difference was the designed late path working, not a bug: all 545 were correction kinds,
  0 were bug kinds ([live run](docs/evidence/M3.1/live/README.md), section 2). No outage-free live day was measured.
- **The 30 s point on the latency curve is one draw.** Windows end every 60 s, a whole multiple of the checkpoint
  interval, so every window met the next checkpoint at the same phase (inferred). p99 30.8 s is one sample of that phase, not
  the 0-to-interval range the design formula covers. The live run at the same 30 s interval measured p99 41.5 s
  ([latency](docs/evidence/M3.1/latency/README.md); [gate review](ledger/reviews/M3.1-gate.md), finding L1). The 30 s
  margin is about 3.5 s, not 14 s.
- **The 60 s interval fails the freshness target, as the design predicted.** Measured p99 61.3 s, predicted 73.4 s
  ([latency](docs/evidence/M3.1/latency/README.md)). 30 s stays the default.
- **Two drills pass under a changed criterion, and the last runs were checked only by the final governor gate.** T1 passed with a
  different injection than the design names (two products held for the whole replay, not stopped for 3 minutes and
  then resumed). T2 never showed a `ProducerFencedException`: the paused TaskManager cancelled its own tasks on its
  JobManager heartbeat timeout before writing, so [D-010](ledger/decisions.md) accepts that self-cancel and moves broker
  fencing to a real-broker test. T3 ran void twice, then passed once the trigger waited for an open transaction
  ([D-011](ledger/decisions.md)). Its expiry label is inferred from the configured pause (180 s) against the configured
  timeout (60 s or 900 s); the drill does not read the broker's disposition of that transaction. The loss case, a transaction that expires between checkpoint and commit, has no
  drill: it rests on a real-broker test that shows the broker aborting a transaction left open past its timeout. The
  re-gate (BLOCK) came before these runs ([gate review](ledger/reviews/M3.1-gate.md)). T11 (Postgres crash) and T13
  (Spark crash) have no drill run.
- **The Spark correction on the live day used `--cutoff`, which skips its own watermark gate.** The operator read the
  Flink watermark by hand (11:15:20.871 at 11:15:35, cutoff 11:05) and saved it ([cutoff.txt](docs/evidence/M3.1/live/cutoff.txt)).
  The read was valid, but the gate was operator discipline ([gate review](ledger/reviews/M3.1-gate.md), L3).
- **CI covers code, not the live stack.** The latest green GitHub run the lead reports is
  [49019072452](https://github.com/DhanushAnegondi/exactly-once-aggregations/actions/runs/49019072452/job/150776086701)
  on `6cc05eb`; its log is not saved in this repository. Three later code-changing commits changed the chaos and drill
  harness and its unit tests (`b4650c8`, `f3ce47a`, `41d7f8d`), and two evidence commits (`205634d`, `d730d50`) came
  between. The lead reports 180 unit and 64 integration passes at `41d7f8d`; no output of that local run is saved
  ([Tests and checks](#tests-and-checks)). CI runs no Flink job, no Spark job, no chaos and no
  drill ([ci.yml](.github/workflows/ci.yml)).
- **Everything ran on one machine.** Local Docker, one TaskManager, one Kafka broker, keyless public Coinbase
  endpoints, no cloud. Timings are laptop timings.

Known issues, all open:

| Issue | Effect | Workaround |
|---|---|---|
| TaskManager dies with `OutOfMemoryError: Metaspace` after many job submissions in one container | The first 5 s latency run served 0 windows and was voided ([latency](docs/evidence/M3.1/latency/README.md)) | Restart the TaskManager before each drill or interval run ([L-013](ledger/lessons.md)). Live runs submit once |
| One failed checkpoint per job, cause not read | The four latency jobs each recorded one failed checkpoint with an undiagnosed cause. The live job's one failure was logged 2 s after submit ("Not all required tasks are currently running") | None needed so far; [gate review](ledger/reviews/M3.1-gate.md) L7 |
| `freshness_s` warns on a quiet product | DOGE had no trades at 10:41 and 10:42, and the warn fired at 189.9 s | Read it as "no trades", not "pipeline late" ([gate review](ledger/reviews/M3.1-gate.md) L6) |
| A Flink REST metric read can be stale | The first T1 run read the same watermark twice and was voided | Read twice and use the fresh value; `drill.py` does ([L-014](ledger/lessons.md)) |
| `compose up` of a profile service without `--no-deps` recreates the jobmanager | The first T2 run lost the running job | Always `--no-deps` next to a live job ([L-014](ledger/lessons.md)) |

## Demo

[scripts/demo.sh](scripts/demo.sh) runs on the live stack (job, ingest, serve and watch up). It restarts the running TaskManager on purpose and can be rerun. In six
steps it prints the Flink job state and checkpoint counts from REST; the newest minute in `serve.agg_1m` and its hour in
`serve.agg_1h`; a crash (`docker compose kill taskmanager`, then `up -d --no-deps taskmanager`) and the seconds until the
job is RUNNING with a new completed checkpoint; the independent [REST oracle](scripts/rest_oracle.py) over the last 10
minutes that are final (ending at least 10 minutes before the watermark); the `dqkit` exit code; and the latest
`watermark_lag_s`, `serve_lag_s` and `stuck_records` from `ops.metric`. It exits non-zero if the oracle or dqkit does.
The captured run ([docs/demo/transcript.md](docs/demo/transcript.md), 2026-12-12 21:31:41 to 21:42:19 UTC, revision
`41d7f8d`; `demo.sh` was uncommitted at run time and committed unchanged with the transcript) took 10 min 38 s and
exited 0. About 9 min 44 s of that, by watermark readings (21:32:16 to 21:42:00), was step 4 waiting for 20 minutes of final history,
because the live job had been restarted at 21:21:47 after the drills; on a stack with that history the run skips the
wait. Excerpt:

```text
== 1. Flink job state and checkpoints (REST http://localhost:8081)
job 8c6aad1fdfabbab53d5a65f92c1e09e2 RUNNING, checkpoints completed=20 failed=1, last id=20 duration=88 ms
== 3. crash: docker compose kill taskmanager, then up -d --no-deps taskmanager
after kill: completed checkpoints=20, job exceptions=0 before the kill
after: state=RUNNING, completed checkpoints=21, job exceptions=1
recovery_s=52.5
== 4. independent REST oracle on the last 10 final minutes
watermark 2026-12-12T21:42:00Z; range 2026-12-12T21:22:00Z to 2026-12-12T21:32:00Z
SUMMARY: rest_rows=60 serve_rows=60 only_in_rest=0 only_in_serve=0 differing_rows=0 gaps=0
rest_oracle exit=0
== 5. dqkit: DQ_CHECKS_DIR=dq/checks uv run python -m dqkit run
dqkit exit=0
== 6. obskit: latest watermark_lag_s, serve_lag_s, stuck_records in ops.metric
 serve_lag_s     | 2026-12-12 21:42:10.808537+00 |   0.0
 stuck_records   | 2026-12-12 21:42:10.810182+00 |   6.0
 watermark_lag_s | 2026-12-12 21:42:07.995469+00 |  25.0
```

What the full transcript shows:

| Check | Result |
|---|---|
| Newest minute, 21:30 UTC | 6 rows, one per product; BTC-USD 1,311 trades. Its hour, 21:00, in `serve.agg_1h`: BTC-USD 5,477 trades |
| TaskManager crash | RUNNING reported after the completed checkpoint count rose from 20 to 21, at 52.5 s; one new job exception; target under 2 min |
| REST oracle, 21:22 to 21:32 | 60 REST rows = 60 served rows, 0 differing, 0 id gaps, exit 0. The range includes the 21:31 minute, and all 60 product-minute rows matched. The capture does not identify the restore checkpoint ID or the replay of any single minute |
| dq checks | 7 checks, 0 rows each, exit 0 |
| obskit | `watermark_lag_s` 25.0, `serve_lag_s` 0.0, `stuck_records` 6.0 |

`stuck_records` is the offset gap between the `agg_1m` log end (uncommitted read) and its last stable offset. The
reported 6 is that gap at the read. Between checkpoints a positive gap is normal; the alert pages when it stays above 0
for 90 s at sampled checks ([alert.py](src/obskit/alert.py)).

The walkthrough of the captured evidence (a websocket trade, `trades`, the Flink window and two-phase commit, the serve
transaction, the 2-hour gap with 63,045 late trades, the Spark dry run with 545 diffs, the apply, the dry rerun with 0
diffs, the REST oracle 931 of 931, and chaos x20) is a small HTML page with Next, Back, Play and Reset:
[docs/demo/whiteboard.html](docs/demo/whiteboard.html), built from [whiteboard.json](docs/demo/whiteboard.json), where
each step names the evidence file its values come from. GitHub does not render it inline. Open it from a clone in any
browser (`xdg-open docs/demo/whiteboard.html`); it needs no network. The page contains 11 steps and a
local screenshot was taken at 390 px. No browser log is saved, so the console and overflow checks are not evidenced here.
The screenshots stay local (`results/screens/` is git-ignored).

## Architecture

![As-built stack: the Coinbase Exchange feed (websocket and REST) feeds ingest, one Kafka transaction per 250 ms, into Kafka trades with 6 partitions; the PyFlink 2.3.1 job with RocksDB state and a 30 s checkpoint to the flink-state volume writes agg_1m and trades_late, 1 partition each, through a two-phase commit; serve reads agg_1m read_committed and does a guarded upsert into PostgreSQL 17.12 (serve.agg_1m, agg_1h and agg_1d views, ops tables); the Spark batch oracle reads trades read_committed, reads the Flink watermark over REST and batch-upserts corrections; obskit watch polls every 10 s, writes ops.metric and ops.alert and posts to a webhook once with no retry; dqkit runs dq/checks/*.sql; GitHub Actions runs uv sync, ruff, unit and integration tests against postgres:17.12 and apache/kafka:4.4.0 services](docs/figures/stack.png)

The as-built stack. Every label traces to a line of code or compose, listed in
[CAPTIONS.md](docs/figures/CAPTIONS.md). Figure source: [stack.html](docs/figures/stack.html), generator
[g_stack.py](docs/figures/src/g_stack.py).

| Module | Lines | Owns |
|---|---|---|
| [`src/streamagg/ingest.py`](src/streamagg/ingest.py) | 455 | Websocket `matches` and `heartbeat`, gap fill from REST, transactional producer, tail rebuild on start, capture and replay |
| [`src/streamagg/flink_job.py`](src/streamagg/flink_job.py) | 111 | PyFlink job: watermarks, 1-minute event-time windows, 10 min allowed lateness, late side output, two EXACTLY_ONCE Kafka sinks |
| [`src/streamagg/serve.py`](src/streamagg/serve.py) | 188 | `read_committed` consumer; batch collapse, guarded upsert and offset compare-and-set in one Postgres transaction |
| [`src/streamagg/spark_oracle.py`](src/streamagg/spark_oracle.py) | 353 | Spark recompute of a day from `trades`, diff with `serve.agg_1m`, one-transaction correction |
| [`src/streamagg/trade.py`](src/streamagg/trade.py) | 216 | Trade and aggregate contract, the frozen product-to-partition table, the one fold both Flink and the tests use |
| [`src/streamagg/timing.py`](src/streamagg/timing.py) | 2 | The allowed lateness constant, shared by the job and the harness |
| [`src/obskit/`](src/obskit/) | 615 in 5 nonempty Python modules | Flink REST, Kafka and Postgres probes, alert rules, `ops.metric` and `ops.alert`, the `watch` loop |
| [`src/dqkit/`](src/dqkit/) | 96 in 2 nonempty Python modules | Runs `dq/checks/*.sql`; a returned row is a violation |
| [`sql/001_init.sql`](sql/001_init.sql) | 104 | `serve` and `ops` schemas, tables, views |
| [`scripts/`](scripts/) | 1,163 in 5 Python files (the 33-line `setup_agents.sh` is not counted) | Chaos and drill harness, REST oracle, Kafka source count, Flink smoke test |

Line counts are `wc -l` at commit `b869193`.

## Data

| Source | What | Notes |
|---|---|---|
| Coinbase Exchange websocket feed, `matches` and `heartbeat` channels ([C1-C3](docs/sources/coinbase.md)) | One `match` message per trade; one heartbeat per product per second carrying `last_trade_id` | No authentication. The docs say messages can be dropped from `matches` and advise fetching missed trades from REST ([C2](docs/sources/coinbase.md)) |
| Coinbase Exchange REST `GET /products/{id}/trades` ([C6](docs/sources/coinbase.md)) | Trades newest first, up to 1000 per page, cursor `after` | Used by ingest to fill gaps, and by the independent oracle. Public limit 10 requests/s per IP ([C5](docs/sources/coinbase.md)); the design keeps to 8 or fewer |

Products, one `trades` partition each, frozen ([interfaces.md](docs/interfaces.md)): BTC-USD 0, ETH-USD 1, SOL-USD 2,
XRP-USD 3, DOGE-USD 4, LTC-USD 5.

A trade record keeps `product_id`, `trade_id`, `price` and `size` (decimal strings, as Coinbase sent them), `time`
(event time, microseconds), `received_at` (ingest wall clock) and `src` (`ws`, `rest` or `replay`). Order ids and side
are dropped at ingest. There is no personal data: this is public market data ([design.md](docs/design.md), section 2).

Grain and keys ([design.md](docs/design.md), section 3):

| Dataset | One row or record per | Key, version |
|---|---|---|
| Kafka `trades` | trade | Kafka key `product_id`; logical id `(product_id, trade_id)`, per product the ids rise by exactly 1 |
| Kafka `trades_late` | trade that reached Flink after the watermark had passed its window end + 10 min | none |
| Kafka `agg_1m` | fire of one window | No Kafka key; logical key `(product_id, window_start)`, version `trade_count` |
| `serve.agg_1m` | product and minute with at least one trade | `(product_id, window_start)`, version `trade_count` |
| `serve.agg_1h`, `serve.agg_1d` | product and UTC hour or day | views over `serve.agg_1m` |
| `ops.consumer_offset` | topic and partition | holds `next_offset` |
| `ops.recon_run`, `ops.recon_diff` | correction run; diffed window | `run_id` = ISO day + the first 16 hex characters of SHA-256 over the canonical recomputed rows |

Recorded in the design before the build ([design.md](docs/design.md), section 2, 2026-12-12 around 07:35 UTC); the raw sample is not preserved in the linked evidence:

| Measure | Value |
|---|---|
| Volume | 12.8 trades/s over all 6 products (1,154 matches in 90 s, websocket) |
| Skew, trades per minute (last 1000 REST trades each) | BTC 1,291, ETH 94, SOL 54, LTC 53, XRP 33, DOGE 3.7 |
| Arrival lag `received_at - time` | p50 0.051 s, p99 0.096 s, max 0.190 s (includes clock skew) |
| Disorder | 0 of 1,154 trades back in time within a product; 0 id gaps |

On the live day the topic held, at 11:14:51 UTC, end offsets 85,640 / 14,246 / 9,387 / 6,477 / 533 / 5,086 for
partitions 0 to 5 ([kafka-offsets-before.txt](docs/evidence/M3.1/live/kafka-offsets-before.txt)). BTC was 70.6% of
the end-offset total (85,640 of 121,369, computed; the total includes control records). In the pre-build sample DOGE
averaged roughly one trade every 16 s, which is why idle partitions matter for the watermark.

## How it works, in figures

![Four hops, each with one invariant and one commit unit: Coinbase websocket to Kafka trades by ingest, no gap and no repeat in each product's trade_ids, one 250 ms Kafka transaction; trades to agg_1m and trades_late by the Flink job, records visible only after the checkpoint completes, one checkpoint every 30 s; agg_1m to serve.agg_1m by serve, the table folds agg_1m up to next_offset with the highest trade_count winning, one Postgres transaction per batch; trades to serve.agg_1m by the Spark oracle, corrected windows equal the recompute and bug diffs are paged, not applied, one transaction per --apply run](docs/figures/fig-1-hops.png)

Exactly once, hop by hop. Each hop has one invariant and one commit unit. The progress marker differs per hop: ingest rebuilds
its committed tail from Kafka on start; Flink's is the checkpoint; serve's is `next_offset`, written in the same Postgres
transaction as the rows; the Spark run's is the `run_id` row, written in the same transaction as the correction.

![Sequence: the KafkaSink's transaction has been open since checkpoint N-1 and its records are invisible to read_committed; the JobManager triggers checkpoint N, the KafkaSource snapshots offsets and sends barrier N, the window operator snapshots state and forwards the barrier, the sink flushes and pre-commits and acks; after checkpoint N completes the sink commits, records become visible, and serve polls them with read_committed](docs/figures/fig-2-checkpoint-2pc.png)

Barrier and two-phase commit. The sink commits after checkpoint completion. Records then become eligible for committed
reads, subject to the partition's last stable offset.

![A 1-minute window ending at W, by trade time: while the watermark is below W a trade joins the window; between W and W + 10 min it re-fires the window; at or past W + 10 min the window state is gone and the trade goes to the trades_late side output; the watermark is the newest event time minus 2 s, and a partition idle for 10 s is not waited for](docs/figures/fig-3-event-time.png)

Event time, watermark and lateness. Each partition contributes its maximum observed event time minus a 2 s
out-of-orderness bound. Flink takes the minimum over active partitions and excludes an input after 10 s of idleness.
Before a window first fires, a trade joins it. After first firing, an accepted late trade fires it again, with a higher
`trade_count`, until allowed lateness expires. On the millisecond axis the first firing is at the window's last included
timestamp (exclusive end minus 1 ms) and cleanup is at that timestamp plus 600,000 ms. After that the side output
receives the trade, and it waits for the Spark correction.

![The serve transaction: an advisory lock taken once at start (a second serve is skipped); consume up to 500 records from agg_1m read_committed; inside one conn.transaction, collapse the batch so the highest trade_count wins, a guarded upsert that only replaces a stored row when excluded.trade_count is greater, and an offset compare-and-set on next_offset; a zero-row offset update means fenced, rollback and exit 75; commit writes serve.agg_1m and ops.consumer_offset together](docs/figures/fig-4-serve-txn.png)

The serve transaction. Rows and the next offset commit together, so a crash between them leaves nothing, and a
replayed older fire cannot move a row back.

![Late path and Spark correction: trades_late is Flink's side output and the operator picks day D from it; spark_oracle.py --day D runs a gate (watermark past cutoff, serve caught up, retention intact, refused with exit 2 or 3), a recompute of trades to the end offsets read_committed, a full-join diff with serve.agg_1m that gives one kind per window, and, only with --apply, one transaction keyed by run_id that upserts missing_in_stream and stream_behind; stream_ahead, value_mismatch and extra_in_stream are bugs, paged and never applied; tables written are serve.agg_1m, ops.recon_run, ops.recon_diff and ops.alert; a rerun with the same rows is a no-op](docs/figures/fig-5-late-correction.png)

Late path and Spark correction. Only the two correction kinds are written. A rerun over the same trades produces the
same `run_id` and changes nothing.

Figure sources and the code line behind every label: [CAPTIONS.md](docs/figures/CAPTIONS.md). Generators:
[docs/figures/src/](docs/figures/src/).

## API ingestion: good practice, no silent loss

The Coinbase docs say the `matches` channel can drop messages and that a client should track the last trade id and
fetch what it missed from REST ([C2](docs/sources/coinbase.md)). Ingest is built around that sentence.

| Practice | Where in code | What proves it |
|---|---|---|
| Per product, `trade_id` is the cursor. A trade at or below the last id is skipped | `handle` in [ingest.py](src/streamagg/ingest.py) | `test_ids_at_or_below_the_committed_tail_are_skipped`, `test_second_trade_of_an_open_batch_is_neither_refetched_nor_repeated` ([test_ingest.py](tests/unit/test_ingest.py)) |
| A match that jumps an id triggers a REST fill of the gap before the match | `handle`, `fetch` | `test_match_gap_is_filled_from_rest_before_the_match` |
| A heartbeat whose `last_trade_id` is ahead of the last id triggers a fill, even when no match arrives | `handle` | `test_heartbeat_gap_is_filled_through_last_trade_id` |
| A fill must return exactly the missing ids, ascending; a short answer is retried, then ingest exits | `fetch` | `test_fill_pages_newest_first_and_returns_ascending_exact_range`, `test_fill_retries_a_short_answer`, `test_fill_that_stays_short_stops_ingest`. Live: in run C a fill for ETH came back short, ingest exited, compose restarted it, and the fill completed 27 s later ([chaos](docs/evidence/M3.1/chaos/README.md), known limits) |
| The producer is transactional (`streamagg-ingest`). Ingest tries to flush a nonempty live batch every 250 ms and splits a batch at 50,000 records per transaction. Pending ids advance as trades are accepted; on restart ingest rebuilds the committed tail from Kafka | `commit`, `live` | `test_failed_commit_raises_and_captures_nothing` (unit), `test_fenced_producer_commit_raises` (integration). Why transactional and not only idempotent: idempotence holds within one producer session ([D-003](ledger/decisions.md)) |
| On start, `init_transactions()` aborts the dead instance's open transaction, then the last id is rebuilt from each partition's `read_committed` tail | `start` | `test_restart_aborts_the_dead_transaction_and_resumes_contiguous` ([integration](tests/integration/test_ingest.py)); T6 live: 5 SIGKILLs, 12,671 trades, 12,671 distinct, ids contiguous in all 6 products |
| A cold start seeds from the websocket `last_match` and never produces it | `handle` | `test_cold_start_last_match_seeds_and_is_not_produced` |
| A long fill is committed in chunks so it cannot overflow the producer queue | `commit` | `test_a_batch_over_the_transaction_cap_commits_in_chunks` (commit `5c38ecb`). Live: after the 2-hour outage the refill wrote 79,335 REST trades in 08:24-11:05 (the sum of the `src=rest` counts in [src-0824-1105Z.txt](docs/evidence/M3.1/live/src-0824-1105Z.txt)) |
| Event time, never wall clock: the Kafka record timestamp is the trade `time` floored to ms, and the Flink job fails on a mismatch | `commit`; `ParseTrade` in [flink_job.py](src/streamagg/flink_job.py) | `test_commit_writes_frozen_partition_event_time_then_capture` |
| Gap and heartbeat age are reported. Reporting is synchronous with a 2 s connect timeout and a 1 s statement timeout; it catches Postgres errors and reconnects on the next call | `heartbeat_gap`, `_reporter` | `test_each_heartbeat_reports_the_gap_before_the_fill_and_zero_when_none`, `test_reporter_never_raises_when_postgres_is_down_and_retries_on_the_next_call` (commit `7ecfba0`) |
| Live ingest appends each committed chunk to a gzip file after the Kafka commit. A crash between the two can leave capture rows missing. Replay needs contiguous per-product ids in the selected capture and an empty destination topic | `commit`, `replay` | `test_replay_refuses_a_capture_with_an_id_gap`, `test_replay_refuses_a_non_empty_topic` (integration) |

What the source showed on the live day: every partition of `trades` held contiguous ids with no id twice over
08:24-11:05 (BTC 72,218 trades, ids 1183442272 to 1183514489), and the REST oracle's own count and id span per product
matched the Kafka count exactly ([live run](docs/evidence/M3.1/live/README.md), section 3). The rows the REST oracle
checked in M3.2 came from websocket trades only: all 13,173 trades in 10:34-10:55 carry `src='ws'`
([report](docs/evidence/M3.2/report.md)).

## Spec targets and measured results

Environment: local Docker, `apache/kafka:4.4.0` (one KRaft node), Flink 2.3.1 with PyFlink (one TaskManager),
`postgres:17.12`, Spark 4.0.5 local[4], one laptop. Targets are from [design.md](docs/design.md) section 2 and
[PLAN.md](PLAN.md).

| Target | Measured | Verdict | Evidence |
|---|---|---|---|
| Freshness p99 < 45 s, window end to row in `serve.agg_1m` | Live, 30 s interval: p99 41.5 s, p50 11.3 s, 228 windows from 10:34, 0 at or over 45 s. After the correction: p99 41.6 s over 264 windows | pass, 3.5 s margin (45 - 41.5) | [live run](docs/evidence/M3.1/live/README.md) |
| Latency curve at 5, 10, 30, 60 s checkpoint intervals | p99 16.9, 21.0, 30.8, 61.3 s on a 15-minute websocket replay, 81 product-minute rows across 14 UTC minute starts each. Prediction 19.0, 23.9, 43.7, 73.4 s | 60 s fails the target, as predicted; 30 s is one phase draw (see [Caveats](#caveats)) | [latency](docs/evidence/M3.1/latency/README.md), [latency.png](docs/evidence/M3.1/latency/latency.png) |
| Recovery after a TaskManager loss < 2 min | Run A: 31.2 to 56.5 s (median 51.3). Run B (T8): 21.2 to 56.4 s (median 46.3), 20 of 20 recovered. Measured from the kill to RUNNING plus a new completed checkpoint | pass | [chaos](docs/evidence/M3.1/chaos/README.md), [recovery-and-rest.txt](docs/evidence/M3.1/chaos/recovery-and-rest.txt) |
| 0 duplicate, 0 missing after 20 forced failures | Run A: 20 of 20 kills; 228 windows; duplicates 0, short 0, missing 0, mismatched 0, extra 0; `serve_version_conflict` 0; Spark 228 batch = 228 stream | pass | [chaos-x20-summary.txt](docs/evidence/M3.1/chaos/chaos-x20-summary.txt) |
| Stream = batch after correction | Dry rerun after apply: 878 batch = 878 stream windows, 0 diffs, exit 0. Apply rerun: same `run_id`, `applied=False` | pass | [live run](docs/evidence/M3.1/live/README.md), section 2 |
| < 0.1% daily diff before correction | Live day: 545 of 878 windows (62.1%, computed) differed, all correction kinds, from the outage. Runs A and B were 40-minute replays and C was a short live run: each showed 0 diffs within its checked scope, before any correction. No full-day result was measured | not met on the live day; 0 diffs in the short runs | [live run](docs/evidence/M3.1/live/README.md), [chaos](docs/evidence/M3.1/chaos/README.md) |
| Independent oracle agrees with `serve.agg_1m` | 10:34-10:55: 121 = 121 rows, 0 diffs, 0 gaps. 08:24-11:05 after the correction: 931 = 931 rows, 0 diffs, 0 gaps | pass | [M3.2 report](docs/evidence/M3.2/report.md), [live run](docs/evidence/M3.1/live/README.md), section 3 |
| dq checks return no rows | Before the correction: exit 1, `trade_id_gap` 5 rows (the outage). After: exit 0, 7 checks, 0 rows | pass after correction | [dq-before.txt](docs/evidence/M3.1/live/dq-before.txt), [dq-after.txt](docs/evidence/M3.1/live/dq-after.txt) |
| Checkpoints keep up | Live job: 94 completed, 1 failed (at submit), duration p50 70 ms, p99 4,261 ms; `/exceptions` 0 entries | pass | [live run](docs/evidence/M3.1/live/README.md), section 1 |
| Drills for the spec's failure table | T1 to T5 each end with a PASS verdict line: T1 with a different injection, T2 by self-cancel ([D-010](ledger/decisions.md)), T3 at 60000 and 900000 with a pending transaction caught ([D-011](ledger/decisions.md)), T4 at 1200 and 300, T5 drill and variants | pass on the verdict lines, confirmed by the final governor gate; T4 day boundary untested, R4, R7, R8, R9 open (see [Limits](#limits)) | [drills](docs/evidence/M3.1/drills/README.md) |
| CI on GitHub | Green at M2.2: runs 48956411504 and 48956617768, 95 unit and 57 integration. Latest green run reported by the lead: [49019072452](https://github.com/DhanushAnegondi/exactly-once-aggregations/actions/runs/49019072452/job/150776086701) on `6cc05eb` | met; the 6cc05eb run's log is not in the repository, and the three later code-changing commits were tested locally only, as the lead reports | [M2.2 review](ledger/reviews/M2.2-review.md), [Tests and checks](#tests-and-checks) |

The definition of done in [PLAN.md](PLAN.md), item by item:

| # | PLAN result | Status |
|---|---|---|
| 1 | `make up` starts Kafka, Flink, Postgres and the Python services | Partly met as written. `make up` starts Kafka, the JobManager, the TaskManager and Postgres, then migrates and creates topics; `make job` submits the job and the app services start under the `app` profile, so processing starts separately ([Makefile](Makefile)) |
| 2 | Data path with no raw event stored in a database | Met. Trades live only in Kafka and in the gzip captures under `data/` |
| 3 | Late path, Spark correction, stream = batch after | Met on the live day ([live run](docs/evidence/M3.1/live/README.md)) |
| 4 | Chaos x20 with 0 dup and 0 missing; five drills | Chaos met. Drills: all five end with a PASS verdict line; T1 with a different injection, T2 and T3 under the changed criteria of D-010 and D-011, T4 without the day boundary. Confirmed by the final governor gate |
| 5 | Latency curve at 5, 10, 30, 60 s | Met for window-end freshness, one run per interval ([latency](docs/evidence/M3.1/latency/README.md)) |
| 6 | `obskit` and `dqkit` used by the services and the gate | Met. `watch` ran through the live day; its alerts are in [snapshot-before.txt](docs/evidence/M3.1/live/snapshot-before.txt) |
| 7 | Independent oracle from Coinbase REST by another vendor | Met, with a fallback: Neon wrote the oracle; it ran out of quota before review, and the review ran on Opus ([report](docs/evidence/M3.2/report.md)) |
| 8 | CI on GitHub, green | Met: M2.2 runs, and [run 49019072452](https://github.com/DhanushAnegondi/exactly-once-aggregations/actions/runs/49019072452/job/150776086701) on `6cc05eb` as reported by the lead |
| 9 | README in the reference pattern | This file, with a captured [Demo](#demo) |

## Failure coverage and results

The design lists 13 failures ([design.md](docs/design.md), section 10). Chaos runs A and B and the T6 and T7 run are in
[chaos](docs/evidence/M3.1/chaos/README.md); T1 to T5 are in [drills](docs/evidence/M3.1/drills/README.md). Runs A
and B check their result with the aggregate-topic fold, the Python capture oracle and the Spark diff. Run C uses the
capture oracle and Spark, plus the Kafka source count, dq checks and a REST sample. The drill checks vary by failure mode.

Chaos x20 (run A, seed 1, 43 min 44 s): 20 kills spread over the 40-minute replay, 7 TaskManager, 7 broker, 6 serve.
Recovery per kill: TaskManager 31.2 to 56.5 s, broker 15.6 to 21.3 s, serve 1.2 to 1.5 s. Result: 28,332 rows read, 0
duplicate keys, 228 windows, 0 duplicates, 0 short, 0 missing, 0 mismatched, 0 extra, Spark exit 0
([chaos-x20-summary.txt](docs/evidence/M3.1/chaos/chaos-x20-summary.txt)). The fold check's two negative controls
(`next_offset` one short; one `trade_count` raised by 1) each exit 1 ([chaos-x20-agg-fold.txt](docs/evidence/M3.1/chaos/chaos-x20-agg-fold.txt)).

Drills T1 to T5 replay a 15-minute slice of the live capture (10:34 to 10:49 UTC, 8,851 trades, all from the
websocket) through `drill.py`, each after a TaskManager restart ([drills](docs/evidence/M3.1/drills/README.md)). The
rows show the final run of each. T2, T3 and the T5 variants were first void or failed; each harness fix has a RED file
before its GREEN, and T2 and T3 are judged by the criteria of D-010 and D-011. The re-gate
([gate review](ledger/reviews/M3.1-gate.md), Re-gate) reviewed the runs before these; the final governor gate ([governance.md](ledger/governance.md), Final gate) read these.

| # | Failure | What must hold | Test or run | Result |
|---|---|---|---|---|
| T1 | Idle partition | Active products keep firing; watermark lag < 60 s; held products re-fire | `drill.py idle_partition` rerun: `watermark_advance_ms=76839`, lag 12.4 s and 8.8 s, 0 on every diff kind; held DOGE 12 re-fires, LTC 263 ([t1-rerun-verdict.txt](docs/evidence/M3.1/drills/t1-rerun-verdict.txt), re-fires in [t1-rerun-agg-fires.txt](docs/evidence/M3.1/drills/t1-rerun-agg-fires.txt)) | pass, but DOGE and LTC were held for the whole replay, not stopped for 3 min and resumed |
| T2 | Zombie TaskManager | Job runs on the standby; producer epochs bumped; the zombie writes nothing after it is unpaused, silenced by its own heartbeat cancel or by Kafka fencing ([D-010](ledger/decisions.md) replaces the design's `ProducerFencedException` log line); 0 dup, 0 missing | `drill.py zombie_taskmanager` after the R3 fix: the epochs of the five highest-numbered agg sink ids each +1 (not the running job's producers; see R4 below), `zombie_silenced_by=self_cancel fenced_log_lines=0`, 0 on every diff kind; the old TaskManager cancelled its tasks at 20:44:28 on its JobManager heartbeat timeout ([t2-r3-verdict.txt](docs/evidence/M3.1/drills/t2-r3-verdict.txt)). Broker fencing: `test_a_new_producer_with_the_same_transactional_id_fences_the_zombie` ([kafka-semantics.txt](docs/evidence/M3.1/drills/kafka-semantics.txt)) | pass per D-010. The final run shows self-cancel and the epoch increases; direct standby placement is recorded in the stage A run ([drills](docs/evidence/M3.1/drills/README.md)), not in the final one. Earlier runs: void, FAIL (harness read no epochs), 3 of 4 design items. The epoch item has no control run (R4) |
| T3 | Transaction timeout | The TaskManager is paused while `agg_1m` holds an open transaction with data ([D-011](ledger/decisions.md)). The 180 s pause exceeds the 60 s timeout and is shorter than the 900 s timeout; nothing is lost outside the pending range | `drill.py txn_timeout --param 60000`: `case=expiry pending=['streamagg-agg1m-0-4'] down_ms=180000 timeout_ms=60000 lost_outside_pending_interval=0`, 0 on every diff kind. A pending transaction was captured; the broker's expiry and the replay of that transaction are inferred from the pause and the timeout, not read ([t3-open-60000-verdict.txt](docs/evidence/M3.1/drills/t3-open-60000-verdict.txt)). `--param 900000`: `case=no_expiry` (derived from the same configured durations), same pending id, 0 on every diff kind ([t3-open-900000-verdict.txt](docs/evidence/M3.1/drills/t3-open-900000-verdict.txt)) | pass per D-011. That an open transaction aborts after its timeout is shown by `test_the_broker_aborts_a_transaction_left_open_past_its_timeout` ([test_kafka_semantics.py](tests/integration/test_kafka_semantics.py)), not by this drill. The two earlier runs were void (no pending transaction caught) |
| T4 | Late burst | Held 20 min: trades in `trades_late`, correction, then the check exits 0. Held 5 min: re-fires only | `drill.py late_burst --param 1200`: `trades_late=6 oracle_check_exit=0`; 6 late = 6 derived by hand; three DOGE windows were missing before apply, then 81 of 81 windows, 0 diffs ([t4-1200-verdict.txt](docs/evidence/M3.1/drills/t4-1200-verdict.txt)). `--param 300`: `trades_late=0`, 81 of 81, 0 diffs, no correction ([t4-300-verdict.txt](docs/evidence/M3.1/drills/t4-300-verdict.txt)) | pass. Day boundary untested (R9); the 300 s re-fire count was not read from `agg_1m` |
| T5 | Redeploy breaks state | Operator uids restore state; removing `sink-trades-late` fails until `--allowNonRestoredState`; conflicts 0 | `drill.py savepoint_redeploy`: 0 on every diff kind, `serve_version_conflict=0` ([t5-drill-verdict.txt](docs/evidence/M3.1/drills/t5-drill-verdict.txt)). [t5_variants.py](docs/evidence/M3.1/drills/t5_variants.py) after the R5 fix: `reordered_restored=True`, `conflicts=0 removed_refused=True removed_allowed=True`; without the flag the variant failed with `Cannot map checkpoint/savepoint state` (submit exit 31) ([t5-variants-r5-verdict.txt](docs/evidence/M3.1/drills/t5-variants-r5-verdict.txt)) | pass. The first variants run crashed in the harness; `count_drops` was never seen failing (R8) |
| T6 | Ingest crash x5 | Ids contiguous, `src='rest'` > 0, no id twice | Run C, live: 12,671 trades, 12,671 distinct, max - min + 1 = n in all 6 products; 5,126 from REST; 33 fills; REST oracle 67 = 67 rows; dq 0 rows ([verify summary](docs/evidence/M3.1/chaos/t6-t7-verify-summary.txt), [Kafka count](docs/evidence/M3.1/chaos/t6-t7-kafka-src-count.txt), [ingest events](docs/evidence/M3.1/chaos/t6-t7-ingest-events.txt), [REST oracle](docs/evidence/M3.1/chaos/t6-t7-rest-oracle.txt), [dq](docs/evidence/M3.1/chaos/t6-t7-dq.txt)) | pass |
| T7 | Broker down 60 s | Flink restores, ingest restarts and fills; 0 dup, 0 missing | Run C: broker down 13:16:07.5 to 13:17:07.9; Flink RUNNING again 13:17:15.46; ingest filled 1,222 trades at 13:17:30 | pass |
| T8 | TaskManager kill x20 | Restart < 2 min; 0 dup, 0 missing | Run B: 20 of 20 recovered in 21.2 to 56.4 s; 228 windows, 0 on every kind; Spark exit 0 ([t8-t9-summary.txt](docs/evidence/M3.1/chaos/t8-t9-summary.txt)) | pass |
| T9 | Serve kill x20 | `serve.agg_1m` equals the fold of `agg_1m`; offsets match | Run B: 20 of 20 recovered in 1.2 to 1.6 s; 228 records fold to 228 rows, 0 differ; `next_offset` 266 = last data offset 265 + 1. An injected exception between upsert and offset update verifies rollback: `test_failure_between_upsert_and_offset_leaves_nothing_and_restart_resumes` ([test_serve.py](tests/integration/test_serve.py)) | pass |
| T10 | Second serve | The advisory lock fails and it exits non-zero; the offset compare-and-set still fences a zombie | First run: exit 0, a defect ([t10-second-serve.txt](docs/evidence/M3.1/chaos/t10-second-serve.txt)). Fixed in `ce78e2f` (`test_main_exit_codes`, [test_serve.py](tests/unit/test_serve.py)). Rerun: exit 69, the first serve kept running ([t10-rerun.txt](docs/evidence/M3.1/drills/t10-rerun.txt)). Fencing: `test_zero_row_offset_update_rolls_back_the_upsert_and_raises` ([integration](tests/integration/test_serve.py)) | pass after the fix |
| T11 | Postgres crash | Serve restarts; lag alert fires then clears; 0 dup, 0 missing | none | not run |
| T12 | Websocket drops a match | The heartbeat triggers a REST fill; output contiguous | `test_heartbeat_gap_is_filled_through_last_trade_id`, `test_match_gap_is_filled_from_rest_before_the_match` ([test_ingest.py](tests/unit/test_ingest.py)) | pass (unit) |
| T13 | Spark crash mid-write | No `recon_run` row; rerun applies once | No kill drill. One-transaction apply and rerun no-op: `test_day_recompute_equals_fold_applies_once_and_picks_up_a_late_trade`; a failed run writes nothing: `test_an_unrepresentable_record_fails_the_run_and_writes_nothing` ([test_oracle_spark.py](tests/spark/test_oracle_spark.py)) | partly covered |

Two limits of these runs ([chaos](docs/evidence/M3.1/chaos/README.md), known limits). Broker kills in run A restart at
once; only run C holds the broker down for 60 s. Recovery is measured to a new completed checkpoint, so it includes up
to one 30 s interval.

## Why the results can be trusted

- **An independent oracle, from a different source and a different model.** Neon (Gemini) wrote
  [rest_oracle.py](scripts/rest_oracle.py) from the Coinbase source card and the interface contract only. It imports the
  standard library, `httpx` and `psycopg`, nothing from `streamagg` ([report](docs/evidence/M3.2/report.md)). It pages
  the Coinbase REST API, buckets trades by UTC minute in Python `Decimal`, and compares all 9 columns. The fact-checker
  confirmed the imports are independent and left "the logic is not shared" unverified, because it did not read `src/`
  ([M3.2-fact-check.md](ledger/reviews/M3.2-fact-check.md)).
- **The oracle and the pipeline share no data path.** In the M3.2 range every trade reached the pipeline over the
  websocket (`src='ws'` on all 13,173), while the oracle reads REST. Neon's first run (10:25-10:30, 27/27) fell inside
  the outage, where serve rows came from the REST refill, so it compared REST with REST; it is not kept as evidence
  ([report](docs/evidence/M3.2/report.md), [M3.2-refute.md](ledger/reviews/M3.2-refute.md)).
- **A negative control flipped from 1 to 0 after the correction.** Over 09:00-10:20, before the correction, the oracle
  exited 1 with 372 minutes only in REST (460 REST rows, 88 served). After the correction the same command exited 0
  with 460 = 460 ([report](docs/evidence/M3.2/report.md), [control-after](docs/evidence/M3.1/live/rest-oracle-0900-1020Z-control-after.txt)).
  The "differing values" path was also seen failing: a live 0.5 s bucket shift gave 9 differing rows, and 4 of 4
  comparator mutants gave one differing column each.
- **A hand-check.** DOGE-USD 10:43 from 4 raw REST trades: volume 13327.7, notional 635.15462, OHLC 0.04764 / 0.04766 /
  0.04764 / 0.04766. Hand, oracle and serve agree ([report](docs/evidence/M3.2/report.md)).
- **A second batch oracle.** Spark recomputes each window from `trades` with its own code and diffs all of them
  (228 = 228 in runs A and B, 79 = 79 in run C, 878 = 878 after the live correction). Its tests pin one hand-computed minute
  ([design.md](docs/design.md), section 6).
- **Every late trade is accounted for.** The per-product trade deltas of the correction sum to 63,045 and equal the
  `trades_late` counts exactly: BTC 50,001, DOGE 315, LTC 3,373, SOL 5,636, XRP 3,720
  ([trades-late-count.txt](docs/evidence/M3.1/live/trades-late-count.txt), [interval-diff.txt](docs/evidence/M3.1/live/interval-diff.txt)).
  The gate reviewer re-derived the same sum from the CSV dumps ([gate review](ledger/reviews/M3.1-gate.md)).
- **The gates were seen failing.** Examples: switching the Flink sink from EXACTLY_ONCE to AT_LEAST_ONCE failed gate 1
  with `assert 2 < 2` ([mutation-at-least-once.txt](docs/evidence/M1.4/mutation-at-least-once.txt)); lateness 0 failed
  gate 3 ([mutation-gate3-lateness-0.txt](docs/evidence/M1.4/mutation-gate3-lateness-0.txt)); the chaos and drill
  harness killed 23 of 23 mutants ([mutants.txt](docs/evidence/M2.1/mutants.txt)); each harness fix in M3.1 has a RED
  file next to its GREEN ([drills](docs/evidence/M3.1/drills/README.md), harness tests).
- **The Kafka guarantees the drills lean on were tested on the real broker.** Two integration tests run against
  `apache/kafka:4.4.0`: `test_a_new_producer_with_the_same_transactional_id_fences_the_zombie` and
  `test_the_broker_aborts_a_transaction_left_open_past_its_timeout`, 2 passed in 27.90 s. Both were seen failing on a
  mutant: a successor producer without `init_transactions` fails the fencing test, and `sleep(15)` cut to `sleep(0)`
  fails the timeout test ([kafka-semantics.txt](docs/evidence/M3.1/drills/kafka-semantics.txt); D-010 and D-011 in
  [decisions](ledger/decisions.md)). They prove what the broker does, not that Flink's sink hits that path in T2 or T3.
- **dq checks catch the real defect.** Before the correction `trade_id_gap` returned 5 rows, one per short product at
  the first window after the hole; after it, 0 ([dq-before.txt](docs/evidence/M3.1/live/dq-before.txt), [dq-after.txt](docs/evidence/M3.1/live/dq-after.txt)).
- **Void runs are reported as void.** T1 run 1 (stale watermark read), T2 run 1 (jobmanager recreated) and the first 5 s
  latency run (dead TaskManager, 0 windows) are kept in the evidence and not counted. Each fix added a failure condition
  and a test ([gate review](ledger/reviews/M3.1-gate.md), "Harness changes during the runs").
- **The gate reviewer re-derived the numbers.** Fable re-computed freshness from the CSV, the trade deltas, the after-
  apply dump, the latency CSVs, the chaos logs and the checkpoint counts, and found them equal
  ([gate review](ledger/reviews/M3.1-gate.md), spot checks 1-8).
- **The agents were audited from a trace.** A hook (`.claude/hooks/trace.py`) logs every Claude Code tool call to
  `ledger/trace.jsonl` (git-ignored, not in a clone). The tracer wrote [agent-runs.md](ledger/agent-runs.md) from it. An
  `ok: true` row only means the tool returned ([lessons](ledger/lessons.md), I-003). Neon and Sol ran outside Claude
  Code and wrote no trace rows (I-008).

## Design, with numbers

Design doc: [docs/design.md](docs/design.md). Contract: [docs/interfaces.md](docs/interfaces.md). Rulings:
[ledger/decisions.md](ledger/decisions.md) and [M0.3-rulings.md](ledger/reviews/M0.3-rulings.md). DDL:
[sql/001_init.sql](sql/001_init.sql). Figures marked "inferred" are estimates in the design, not measurements.

| Choice | Evidence | Source |
|---|---|---|
| PyFlink with a 2PC Kafka sink and a Python serve, not Spark Structured Streaming or a plain Python consumer | All three arms are estimates in the design, not runs. The plain consumer is estimated cheaper on every cost line (0.15 GB RAM against 3.1 GB, inferred) and loses only on what the project must show: barriers, RocksDB, 2PC, fencing, watermarks. Spark was judged dominated: the same estimated cost, a sink that would need idempotent or transactional handling keyed by batch ID, and late-data behavior that depends on the watermark and the query | [design.md](docs/design.md), section 8 |
| Ingest producer is transactional, not only idempotent | Idempotence holds within one producer session; a batch in flight at a crash could land after the restart read the tail, and the REST fill would write those ids again. Cost: up to 4 commits/s at the 250 ms cadence | [D-003](ledger/decisions.md), [design.md](docs/design.md) section 4 |
| `trade_count` is the row version | The trade set of a window only grows, so the count rises strictly per fire, and it also orders a Spark correction above a stream fire. A fire counter was unverified on PyFlink's aggregate path | [D-004](ledger/decisions.md), [design.md](docs/design.md) section 6 |
| 10 min allowed lateness is a configured allowance, not a percentile | Measured feed lateness is under 0.2 s. Lateness is judged against the watermark, not the wall clock, and the 10 minutes are not a guarantee tied to outage length: a long outage can produce late records when other products advance the watermark. The live outage of about 2 h did that | [design.md](docs/design.md), section 5 |
| Watermark: 2 s bound, 10 s idleness | 2 s is about 10.5x the measured max arrival lag (0.190 s). DOGE trades about every 16 s, so without idleness its partition would hold the merged watermark back | [design.md](docs/design.md), section 5 |
| 30 s checkpoint interval | Predicted p99 about 14 + 0.99 x interval: 43.7 s at 30 s, 73.4 s at 60 s. Measured 41.5 s live at 30 s and 61.3 s on replay at 60 s | [design.md](docs/design.md) section 5, [latency](docs/evidence/M3.1/latency/README.md) |
| Sink `transaction.timeout.ms=900000`, the broker's maximum | 3.75x the bound the Flink docs ask for (checkpoint timeout 2 min + max restart 2 min). T3 at 60000 paused the TaskManager for 180 s with a pending transaction and ended with 0 missing; expiry and replay are inferred from the configured durations ([t3-open-60000-verdict.txt](docs/evidence/M3.1/drills/t3-open-60000-verdict.txt)), and the abort after timeout is shown by the real-broker test | [design.md](docs/design.md), section 4 |
| `agg_1m` and `trades_late` on 1 partition | About 6 rows a minute, and one partition keeps serve's offset logic trivial. Reverse at more than 1k rows/s | [D-006](ledger/decisions.md) |
| Hourly and daily figures are views | They cannot drift from the 1-minute table. `serve.agg_1m` is at most 6 x 1,440 = 8,640 rows a day (inferred) | [design.md](docs/design.md), sections 1 and 2 |
| Exact money | Decimal strings in JSON, Python `Decimal` in Flink, `numeric` in Postgres, `DecimalType(18,8)` in Spark. `scale_overflow` fails on volume scale > 8 or notional scale > 16 | [design.md](docs/design.md), section 6 |
| `retention.ms=-1` disables time-based expiry for the three provisioned topics | Records carry event-time timestamps, so a replayed capture would expire on landing under a time limit. About 0.22 GB a day at 12.8 trades/s (inferred) | [design.md](docs/design.md), section 2 |
| A third process, `watch`, runs obskit | Observability must keep running when serve is down | [D-005](ledger/decisions.md) |
| Late signal is `late_trades_10m` from `trades_late`, not Flink's `numLateRecordsDropped` | PyFlink counts that metric only when there is no late side output, and this job has one | [D-008](ledger/decisions.md) |

Memory budget, steady state 5.95 GB; with Spark 8.95 GB; with the standby TaskManager 8.45 GB. Spark and the standby
never run together, so the worst case stays under about 11 GB free ([design.md](docs/design.md), section 9). The
TaskManager reserves 384 MiB task off-heap for PyFlink direct memory: with 0 it ran out of direct memory (reproduced),
with 384 MiB it survived 20 of 20 submissions and 26 failovers on a poison record ([M1.4 Neon review](ledger/reviews/M1.4-neon.md)).

## Operations

There is no scheduler. Ingest, serve and watch are long-running compose services; the Flink job is submitted once with
`make job`; Spark and dqkit run on demand. Watch-generated alerts are recorded in `ops.alert`, logged and, if
`OBS_WEBHOOK_URL` is set, sent with at most one webhook attempt per alert transition and no retry. Spark inserts its
restatement and reconciliation alerts directly into `ops.alert`. `ops.alert` stays the record
([design.md](docs/design.md), section 11).

### Exit codes

| Program | Code | Meaning | What to do |
|---|---|---|---|
| `streamagg-ingest` | 0 | A replay reached the end of its capture | Nothing |
| | 1 | Uncaught runtime exceptions generally exit 1: a REST fill that stays short, a Kafka commit error, a closed websocket, a Coinbase `error` message | Restart it. Start aborts the open transaction and rebuilds the tail, so a restart is safe (compose restarts it) |
| | 2 | Bad arguments or an unknown product in `PRODUCTS` | Fix the configuration |
| `streamagg-serve` | 0 | `run` returned `drained`; only the test harness stops at the log end | Nothing |
| | 65 | An undecodable `agg_1m` record; the undecodable batch writes nothing and earlier batches stay committed | Do not restart blindly. Read the record at `ops.consumer_offset` |
| | 69 | Another serve holds the advisory lock; this one wrote nothing | Do not restart in a loop. One serve is already running |
| | 75 | Fenced: the offset moved under this serve; the transaction rolled back | Restart. It seeks the offset stored in Postgres |
| `spark_oracle.py` | 0 | Dry run: no diffs. Apply: only correction kinds, applied (or already applied: same `run_id`) | Nothing |
| | 1 | Dry run: at least one diff. Apply: the current diff includes at least one bug kind (`stream_ahead`, `value_mismatch`, `extra_in_stream`). A newly inserted run records a page-severity row in `ops.alert`; an existing run ID writes no further row | Dry run: run again with `--apply`. Apply: investigate `ops.recon_diff` |
| | 2 | Gate refused: the Flink watermark is not past the cutoff, or serve has not caught up | Retry once the watermark passes D+1 00:10 UTC and serve has caught up. `--cutoff` bypasses only the watermark gate |
| | 3 | Retention trimmed a `trades` partition past the day's start | The day can no longer be corrected from Kafka |
| | 4 | Recompute refused: a duplicate `(product_id, trade_id)` or a rejected record; nothing written | Treat as an ingest bug |
| `dqkit run` | 0 | Every check returned 0 rows | Nothing |
| | 1 | At least one check returned rows | Read the printed samples |
| | 2 | Bad usage, an empty checks folder, or a check failed to run | Fix the setup |
| `obskit watch` | 0 | Stopped by SIGINT or SIGTERM | Nothing. Any other exit is an unhandled error (Python's default 1) |
| | 2 | Bad arguments | Fix the command |

Sources: [ingest.py](src/streamagg/ingest.py) (`main`; exit 2 tested by `test_bad_replay_arguments_exit_2` and
`test_unknown_product_in_env_exits_2`; "All failures exit 1" in [M1.md](ledger/handoffs/M1.md)),
[serve.py](src/streamagg/serve.py) `main` (tested by `test_main_exit_codes`),
[spark_oracle.py](src/streamagg/spark_oracle.py) (`GATE, RETENTION, REJECTED = 2, 3, 4`, `run`),
[dqkit/\_\_main\_\_.py](src/dqkit/__main__.py), [obskit/\_\_main\_\_.py](src/obskit/__main__.py). The `obskit` and
ingest exit-1 rows are read from the code; no capture shows them.

### Runbook

SQL runs through `docker compose exec -T postgres psql -U streamagg -d streamagg`; `psql` is not on the host
([L-004](ledger/lessons.md)).

| Task | Command |
|---|---|
| Start the stack | `make up` (Kafka, JobManager, TaskManager, Postgres; then migrations and topics) |
| Submit the job, first time | `make job` |
| Resume the job after a cancel | `make job CHECKPOINT=<path to chk-N>`. Without `CHECKPOINT`, `make job` refuses while a retained checkpoint exists; pass the latest retained checkpoint you want, so a resume never skips input or aborts a prepared transaction it could have committed |
| Start ingest, serve and watch | `docker compose --profile app up -d ingest serve watch` |
| Run the dq checks | `DQ_CHECKS_DIR=dq/checks uv run python -m dqkit run`, with `.env` sourced |
| Check a day against batch (dry run) | `docker compose --profile batch run --rm spark /opt/streamagg/src/streamagg/spark_oracle.py --day D` |
| Correct a day | the same with `--apply`. Without `--cutoff` it exits 2 until the watermark passes D+1 00:10 UTC and serve has caught up; retry then. `--cutoff` skips only the watermark gate. With `--cutoff`, read the window watermark from Flink REST first and save it ([cutoff.txt](docs/evidence/M3.1/live/cutoff.txt)) |
| Check served rows against Coinbase | `uv run python scripts/rest_oracle.py --start <UTC> --end <UTC>`, with `end` at most the watermark minus 10 min |
| Stop | `make down` |

- After a long ingest outage, trades can arrive behind the watermark. If they do, expect `late_trades_10m` to warn and
  served rows to be short for the outage. Correct the day with Spark, then rerun dq and the REST oracle on the range ([Postmortem](#postmortem-a-two-hour-ingest-gap-became-63045-late-trades)).
- Restart the TaskManager before each drill or latency run; record any exit 239 ([L-013](ledger/lessons.md)).
- Start any profile service next to a running job with `--no-deps` ([L-014](ledger/lessons.md)).
- Count a topic from offset 0 and filter by event time. Never seek a count with `offsets_for_times`: event-time
  timestamps do not rise along the log after a refill ([L-011](ledger/lessons.md)).
- One heavy job at a time: Spark and the standby TaskManager never run together.

### Data-quality checks

Each check is a SQL file under [dq/checks/](dq/checks/) that returns the violating rows; zero rows is a pass. `dqkit`
runs them in one repeatable-read transaction and records `dq_violations` in `ops.metric`. None uses the wall clock, so
they are safe on a replay.

| Check | Fails when |
|---|---|
| `window_contiguity` | A row's `trade_count` differs from `last_trade_id - first_trade_id + 1` |
| `trade_id_gap` | A product's window does not start at the previous window's `last_trade_id + 1` |
| `ohlc_bounds` | Open or close is outside `[low, high]` |
| `notional_bounds` | Notional is outside `[volume x low, volume x high]` |
| `scale_overflow` | Volume scale > 8 or notional scale > 16 |
| `recon_counts` | An `ops.recon_run` row's corrected or bug count differs from its `ops.recon_diff` rows |
| `correction_lost` | A corrected window in `ops.recon_diff` has no batch payload, is missing from `serve.agg_1m`, holds a lower count than the batch row, or has the same count with different values or ids |

### Alerts

From `RULES` in [alert.py](src/obskit/alert.py). An alert fires when the value is above the threshold (for the hold
time, where one is set) and resolves when it falls back.

| Metric | Warn above | Page above | Hold |
|---|---|---|---|
| `watermark_lag_s` | 60 | 1,200 | - |
| `checkpoint_duration_p99_ms` | - | 15,000 | - |
| `checkpoint_failures_5m` | - | 0 | - |
| `late_trades_10m` | 0 | - | - |
| `serve_lag_s` | - | 120 | - |
| `stuck_records` (gap between the `agg_1m` uncommitted end and its last stable offset) | - | 0 | 90 s |
| `ingest_gap` | - | 0 | 10 s |
| `ingest_heartbeat_age_s` | - | 10 | - |
| `freshness_s` | 180 | - | - |
| `serve_version_conflict` | - | 0 | - |
| `dq_violations` | - | 0 | - |
| `job_not_running` | - | 0 | - |
| `restatement` (Spark writes the warning directly) | 0 | - | - |

On the live day ([live run](docs/evidence/M3.1/live/README.md), section 1): `serve_lag_s` paged once at stack start
(about 7,733.5 s) and resolved 13 s later; `freshness_s` warned 7 times; `late_trades_10m` warned once (3,720) and resolved;
the correction raised one `restatement` warn. No `stuck_records`, `watermark_lag_s`, checkpoint, conflict or dq alert
fired.

## Postmortem: a two-hour ingest gap became 63,045 late trades

Sources: [live run](docs/evidence/M3.1/live/README.md), [M3.2 report](docs/evidence/M3.2/report.md),
[STATE.md](ledger/STATE.md), [gate review](ledger/reviews/M3.1-gate.md).

**What happened.** It was not a crash. During the M1 build, ingest ran only as two short smoke captures, started at
08:23:38 and 08:25:17 UTC (644 and 1,082 trades, [M1 handoff](ledger/handoffs/M1.md)); the first records in `trades` are
from 08:23:39. The live services (ingest, serve, watch) were first started at 10:33, after the M1 fixes were merged and
the Flink job was redeployed from savepoint 28 at 10:27:08. On start, ingest read its committed tail (the 08:26 trade ids)
and filled the whole 2-hour gap from REST. That turned a development pause into the largest late-data event in the
saved experiments. The monitor was not running during the gap.

**Timeline (UTC, 2026-12-12).**

| Time | Event |
|---|---|
| 08:23:39 | First trade record in `trades` |
| 08:26 | Last minute of the second smoke capture; the stream partly fired it for BTC, LTC, SOL and XRP |
| 10:27:08 | Flink job `9ed54f74` RUNNING, restored from savepoint 28 |
| 10:32:54 | `watch` starts: `serve_lag_s` pages at about 7,733.5 s, 6 `freshness_s` warns |
| 10:33 | Ingest starts and fills the gap from REST, one product at a time: ETH at 10:33:05, XRP at 10:33:07 |
| 10:33:20 | `late_trades_10m` warns (3,720); resolves 10:39:16 |
| 10:34 | First full minute after the restart; from here the rows come from the websocket |
| before 11:15 | M3.2 REST oracle, watermark 11:05:23 at its start: 10:34-10:55 matches 121/121; the 09:00-10:20 control exits 1 with 372 minutes only in REST |
| 11:14:26 | Snapshot before any write: 63,045 records in `trades_late` |
| 11:15:35 | Watermark read 11:15:20.871; cutoff 11:05, scope ends 10:55 |
| after 11:15:35 | Spark dry run: 545 diffs. Apply: `run_id=2026-12-12-e5c992743342703f`; its restatement alert is stamped 11:17:48.882 ([snapshot-after.txt](docs/evidence/M3.1/live/snapshot-after.txt), line 42). Dry rerun: 0 diffs. Apply rerun: `applied=False` |
| 11:20:24 | SQL snapshot after |
| not timed here | REST oracle 08:24-11:05: 931/931; control 09:00-10:20: 460/460, exit 0 |

**Why serve was short.** The fills ran one product at a time. Once the first products had filled, the window watermark
moved past 10:23, so most later fills arrived more than 10 minutes behind their windows and went to `trades_late`
([report](docs/evidence/M3.2/report.md); the watermark explanation is inferred from the fill log and the per-product
results). ETH filled first and was complete: 170 served rows, 0 diffs. XRP matched 8 of 80 minutes in the control
range. BTC, LTC, SOL and DOGE had no rows for most of 08:27 to 10:21.

**Impact.** 63,045 trades (BTC 50,001, DOGE 315, LTC 3,373, SOL 5,636, XRP 3,720), latest event 10:21:59.964480, were
missing from `serve.agg_1m` until the correction. `trades_late` shows an end offset of 63,048; the 3 extra offsets are
transaction markers. The correction restated 545 windows: 541 `missing_in_stream` and 4 `stream_behind` (the 08:26
windows of BTC, LTC, SOL and XRP). The largest hour was 09:00 BTC: 0 rows before, 60 after, 30,229 trades. Within the checked
ranges, Kafka trade ids were contiguous and unique, the correction deltas matched the `trades_late` counts by product,
and the recompute and the REST comparison matched the served aggregates.

**Root cause.** A designed limit, not a bug. Allowed lateness is a configured 10 minutes (design section 5), and
the outage was about 2 hours. Everything past the budget is the Spark correction's job.

**What worked.** The REST fill restored contiguous ids for all 6 products. The late side output kept every late trade
in a topic. `trade_id_gap` caught the hole (5 rows), the M3.2 oracle's negative control caught it independently, and
the correction closed both (dq 0 rows, control 460/460).

**What it cost.** Served rows stayed short for about 45 minutes after the restart (10:33 to the apply, which recorded a restatement at
11:17:48.882 UTC, roughly 45 minutes into the resumed run; inferred from the times above). The correction needed an operator read of the watermark because the run used `--cutoff`.

**Lesson.** A restart after a long stop is a late burst. Expect `late_trades_10m`, and correct the day.

**Also found: obskit read no watermark from the live job until `8d8f5f0`.** obskit looked for the window vertex by the
operator uid `win-agg-1m` and read `currentOutputWatermark`. On the live job the vertex is named
`TumblingEventTimeWindows -> ...` and `/watermarks` returns only `currentInputWatermark`, so `watermark_lag_s` was
always `None` and its alert could never fire. The Neon review of M1.4 found it ([M1.4-neon.md](ledger/reviews/M1.4-neon.md),
finding 1). The unit test's fake job had the vertex name `win-agg-1m: Window`, so the test encoded the same wrong
assumption (commit `8d8f5f0` changes it). Fixed at 10:38; the live lag then read 18.3 s ([STATE.md](ledger/STATE.md)).
Over the live run `watermark_lag_s` has 163 samples where the other metrics have 193
([live run](docs/evidence/M3.1/live/README.md)); the 30 fewer samples are consistent with roughly five minutes before the fix at the configured nominal 10 s cadence
(inferred). Lesson: read names from the live REST API before coding a probe against them.

## Limits

- **One machine.** One broker, one TaskManager. JobManager high availability is not configured; manual checkpoint
  submission with `make job CHECKPOINT=<latest chk>` is available ([design.md](docs/design.md), crash table). JobManager
  crash recovery was not exercised in these runs.
- **Freshness margin is thin.** 3.5 s at 30 s over 39 UTC minute starts of live data (10:34 through 11:12 inclusive, 228 windows); one replay draw per interval on the curve.
- **"Equal count means the same set" holds within one restored state lineage.** A restore that drops window state
  restarts a window at count 1 over a different set; an equal count with other values is then rejected and counted as
  `serve_version_conflict` ([design.md](docs/design.md), section 6). T5 restored from savepoints with 0 conflicts, but
  with 0 re-fires in the original drill and the earlier variants attempt, so the `count_drops` check had nothing to catch
  and was never seen failing (re-gate R8, [gate review](ledger/reviews/M3.1-gate.md)). The final variants verdict reports
  0 diffs and 0 conflicts and no re-fire count; "no window restarts at count 1" rests on the oracle's 0 short and 0
  mismatched.
- **If a completed checkpoint depends on a Kafka transaction that expires before commit, its output can be lost** until
  the Spark correction ([design.md](docs/design.md), crash table). No drill holds a pre-committed transaction past the
  timeout: T3 caught a transaction that was still open, and that the broker expired it and Flink replayed its window is
  inferred from the configured durations ([D-011](ledger/decisions.md)). The broker's abort of an open transaction is
  shown only by `test_the_broker_aborts_a_transaction_left_open_past_its_timeout`.
- **T2's epoch item has no control run and read the wrong ids (re-gate R4, final gate).** The harness reads the five
  highest-numbered agg sink ids on the broker ([drill.py](scripts/drill.py), `txn_epochs`). In the T3 runs the live
  producer was `streamagg-agg1m-0-4` while the highest id was `-0-240`
  ([t3-open-900000-verdict.txt](docs/evidence/M3.1/drills/t3-open-900000-verdict.txt)), so the ids T2 read were most
  likely not the paused TaskManager's producers. T2 still passes D-010 on self-cancel and 0 diffs
  ([drills](docs/evidence/M3.1/drills/README.md), [gate review](ledger/reviews/M3.1-gate.md)).
- **The T2 harness's `replay.wait()` is not asserted by a test (re-gate R7).** The branch did not fire in the runs.
- **T4 is untested across a day boundary (re-gate R9).** No capture spans 00:00 UTC; captures start 2026-12-12 08:23
  UTC, so the Spark correction of a late burst that straddles two days has not run.
- **The correction is manual.** The operator picks the day; nothing reads `trades_late` to choose it.
- **Webhook alerts get at most one attempt per alert transition.**
- **Coinbase can drop websocket messages.** Ingest fills from REST, so it depends on REST returning every id; a fill
  that stays short stops ingest.

### Not built

| Item | Status |
|---|---|
| Avro and a schema registry | JSON with a versioned contract test ([design.md](docs/design.md), section 12) |
| Prometheus, Grafana | obskit polls Flink REST into `ops.metric` |
| S3 or MinIO for checkpoints | A local volume |
| Rescale from 8 to 16, hot keys, unaligned checkpoints | One TaskManager; max parallelism fixed at 128 keeps a rescale possible |
| "Checkpoint under 10 s at 200 GB" | State is about 13 KB (inferred); measured checkpoint p99 was 4,261 ms live |
| Session windows, 48 partitions, Testcontainers, 7 synthetic days | 6 products, compose services in CI, live data and captured replays |
| JobManager high availability | Not configured |
| Drills T11, T13 as runs; T4 across 00:00 UTC | Not run (see the failure table) |
| RabbitMQ, Airflow, Kubernetes | Non-goals in [PLAN.md](PLAN.md) |

## Run it

Prerequisites: Docker with Compose v2, GNU make and uv. Developed with Python 3.12.

```bash
cp .env.example .env            # set PGPASSWORD
make up                         # Kafka 4.4.0, Flink 2.3.1, Postgres 17.12; migrations and topics
make job                        # submit the PyFlink job (30 s checkpoints)
docker compose --profile app up -d ingest serve watch
uv run pytest tests/unit -q     # needs no Docker
make down
```

Flink's UI is at `http://127.0.0.1:8081`, Kafka at `127.0.0.1:9092`, Postgres at `127.0.0.1:5432` (`PG_PORT` in
`.env`). The Coinbase endpoints need no key. Captures under `data/`, logs under `logs/` and the Docker volumes are not
in git.

## Tests and checks

| Command | Runs | Result |
|---|---|---|
| `uv run pytest tests/unit -q` | Trade contract, ingest, serve, obskit, dqkit, REST oracle, chaos and drill harness | The lead reports 180 passed at `41d7f8d`; no output capture is saved. The fact-check reports 168 passed in 1.24 s in the public CI log at `6cc05eb` |
| `uv run ruff check .` | Lint, whole repository | No local output saved. The fact-check reports lint green in the public CI log at `6cc05eb` |
| `uv run pytest tests/integration -q` | Against real Postgres and Kafka: schema, serve, ingest, dq checks, obskit, chaos SQL, Kafka fencing and transaction timeout | The lead reports 64 passed at `41d7f8d`, run on the local compose stack next to the live job; no output capture is saved. The fact-check reports 64 passed in 75.30 s in the public CI log at `6cc05eb` |
| `uv run pytest tests/flink` | The Flink job on the compose stack: read_committed invisibility gate, restore, lateness, 25 failovers | 4 passed in 327.47 s ([green-fix-round.txt](docs/evidence/M1.4/green-fix-round.txt)) |
| `uv run pytest tests/spark -q` | The Spark oracle in its container: recompute, gate, retention, duplicates, apply once | 20 passed in 307 s at `f6d2775` ([M1.8-fix-review.md](ledger/reviews/M1.8-fix-review.md)) |

CI ([ci.yml](.github/workflows/ci.yml)) runs `uv sync --locked`, `ruff check`, the unit tests and the integration tests
against `postgres:17.12` and `apache/kafka:4.4.0` services, with actions pinned to commit SHAs. It does not run the
Flink or Spark suites. The CI gate was seen failing for real: run 48956095339 on an unquoted int64 in the workflow YAML
([L-006](ledger/lessons.md)) and run 48956171761 on a real integration failure
([M2.2 review](ledger/reviews/M2.2-review.md)).

## How it was built

Claude Code agents built it on 2026-12-12, one milestone at a time. Each [PLAN.md](PLAN.md) row names an owner agent,
the skills it must load, a model and a reviewer. A governor agent (Fable) audits each handoff against that table using
the tool-call trace, and a tracer agent (Haiku) keeps the run table ([agent-runs.md](ledger/agent-runs.md)) and turns
mistakes into lessons ([lessons.md](ledger/lessons.md), L-001 to L-014). The project memory is in [ledger/](ledger/):
[STATE](ledger/STATE.md), [decisions](ledger/decisions.md), [governance](ledger/governance.md),
[lessons](ledger/lessons.md), [handoffs](ledger/handoffs/) and [reviews](ledger/reviews/).

Every review is filed verbatim in [ledger/reviews/](ledger/reviews/). Verdicts: the M0.3 design got BLOCK from both
Neon and Opus, then SHIP WITH FIXES on the Neon re-gate; M1.4 got BLOCK, then SHIP from Neon after a fix round; M1.8 got BLOCK, then SHIP WITH FIXES; M1.3,
M1.5, M1.6, M1.7, M2.1, M2.2 and M4.1 got SHIP WITH FIXES; the M3.2 fact-check failed the deliverable as incomplete
while passing the oracle logic, and the refute review ruled HOLDS WITH FIXES; the M3.1 gate (Fable) is BLOCK on the
drills and the T10 exit code, and its re-gate stayed BLOCK on T2 and T3. The final T2, T3 and T5 variants runs came
after the re-gate under the lead's rulings D-010 and D-011. The final governor gate (Fable) read their verdict lines and
logs, confirmed each PASS, and sent back three record gaps and the T2 epoch wording, all fixed; its verdict is
ACCEPT-WITH-LIMITS ([governance.md](ledger/governance.md), Final gate). M1.2 (the DDL) got PASS WITH NOTES from a
Sonnet data-reviewer standing in for Neon, filed only at the final gate ([M1.2-review.md](ledger/reviews/M1.2-review.md)).
The M4.2 README fact-check (Sol) returned FAIL with 11 findings; all were applied and not re-checked
([M4.2-factcheck-sol.md](ledger/reviews/M4.2-factcheck-sol.md)).

Model fallbacks and deviations ([STATE.md](ledger/STATE.md), [governance.md](ledger/governance.md)):

- Sol hit its usage limit at M0.3; that review ran as data-reviewer on Opus, beside Neon.
- Neon ran out of quota at about 10:50 UTC. The M4.1 design review moved to Sonnet. The M3.2 oracle, which Neon had
  written, was fact-checked and refuted on Opus, and the lead fixed 4 oracle defects test-first.
- The lead fixed the serve T10 exit code and the design's `--cutoff` wording itself, not the M1 owner.
- Both parts of this README ran on Opus, not Sonnet, because the previous project's README was criticised.
- The cicd-engineer (M2.2) skipped `ponytail-review` and `poteto-mode`; not sent back, because the code review and four
  green CI runs covered it. Two other skill-skip flags were false positives: skills preloaded by agent frontmatter leave
  no trace row ([L-012](ledger/lessons.md)).

| Milestone | Commits | What landed |
|---|---|---|
| M0 design and runtime | `9ec0f92`, `97a1d38`, `ac0a4c5`, `ae68d0f`, `e45783b`, `c67b3ce` | Harness, design and interfaces, revision 1 after two BLOCK reviews, compose stack |
| M1 build | `8421d9e`, `ef6834f`, `118e650`, `7b81e42`, `7cad26c`, `e884cdc`, `003b891`, `ee4d9c3`, `420a190` | DDL, trade contract, dqkit, obskit, serve, ingest, Flink job, Spark oracle, lead merge fixes |
| M1 fix round | `c31ee80`, `65ff635`, `1454869`, `7ecfba0`, `8d8f5f0` | Oracle gate, TaskManager off-heap, Flink gates, ingest reporter, obskit watermark |
| M2.2 CI | `cbfa563`, `28f5627`, `b457dc5`, `9cd8ea1` | Workflow, YAML float fix, stuck-records race fix |
| M2.1 harness | `c723625`, `fcf1cb2`, `3566b96` | Chaos and drill harness, standby TaskManager |
| M4.1 figures | `e9c299a`, `720c27f`, `e3bca50`, `7932f7f` | Stack diagram and five figures, review fixes |
| M3.2 oracle | `b49cc15` | Independent Coinbase REST oracle |
| M3.1 proof | `fc44f81`, `21474c0`, `67251c6`, `caa5475`, `ce78e2f`, `b869193` | Live run and correction, chaos x20 and T6-T10, drills, latency curve, T10 fix and rerun |
| M3.1 drills and fixes | `735dd8b`, `b717f82`, `20dd468`, `ad89f1d`, `42cb38c`, `0140493`, `b4650c8`, `205634d`, `f3ce47a`, `d730d50`, `41d7f8d` | T2 on the fixed harness, T3 void twice, T4, T5 drill and variants; real-broker fencing and timeout tests (D-010, D-011); T3 with the open-transaction trigger; R3, R5, R6 harness fixes, T2 and T5 variants reruns; chaos reset with `--no-deps` |

## Credits

- Market data: Coinbase Exchange public market data, websocket feed and REST API. The Coinbase docs describe it as "our
  traditional feed which is available without authentication" ([C1](docs/sources/coinbase.md)). Bulk captures stay
  under the git-ignored `data/`, but this repository does track market data and derived works: real trade records
  ([interfaces.md](docs/interfaces.md), [trades-first-record.txt](docs/evidence/M3.1/live/trades-first-record.txt),
  [test_trade.py](tests/unit/test_trade.py)), per-minute aggregates in the evidence CSVs, the figures and the demo
  whiteboard. The fact-check reports that Coinbase's Market Data Terms of Use limit use to personal or research purposes
  and require prior written consent to redistribute market data or derived works; this project could not fetch the terms
  to confirm (HTTP 403), so that is unverified. Whether Coinbase has consented to any of this material is also unverified.
- Logos in the figures: fetched by the `stack-diagram` skill from svgl and the gilbarbara logos collection; source URL
  per icon in [manifest.json](docs/figures/src/icons/manifest.json) ([CAPTIONS.md](docs/figures/CAPTIONS.md)).
- Figure style: "A Visual Guide to Agent Harnesses" by Maarten Grootendorst, replicated in
  [docs/style/figure-style.md](docs/style/figure-style.md) ([D-009](ledger/decisions.md)).
- Font: Inter, from the official rsms/inter release, SIL Open Font License 1.1 ([LICENSE.txt](docs/style/fonts/LICENSE.txt)).
- Installed skills, agents and their sources: [.claude/SOURCES.md](.claude/SOURCES.md).

## Repository layout

| Path | What it holds |
|---|---|
| `src/streamagg/` | ingest, the Flink job, serve, the Spark oracle, the trade contract |
| `src/obskit/`, `src/dqkit/` | Observability library and `watch` loop; data-quality runner |
| `dq/checks/` | The 7 check SQL files |
| `sql/001_init.sql` | Schemas, tables, views |
| `scripts/` | `chaos.py`, `drill.py` (harness), `rest_oracle.py` (independent oracle), `demo.sh`, `kafka_src_count.py`, `smoke_flink.py`, `setup_agents.sh` |
| `tests/` | `unit/`, `integration/` (Postgres and Kafka), `flink/`, `spark/` |
| `docker/`, `docker-compose.yml`, `Makefile` | Flink, Spark and app images; the stack; `make up`, `make job`, `make check` |
| `docs/design.md`, `docs/interfaces.md` | Design and the contract |
| `docs/sources/` | Source cards: Coinbase, Flink, Kafka, Python clients, Spark |
| `docs/evidence/` | M1.4 Flink gates, M2.1 harness, M3.1 live run, chaos, drills and latency, M3.2 oracle |
| `docs/demo/` | The demo transcript and the whiteboard walkthrough (HTML and its JSON spec) |
| `docs/figures/` | The stack diagram and five figures, with HTML sources and generators |
| `docs/style/` | Figure style and the Inter font |
| `docs/spec/` | The two reference READMEs this one follows |
| `ledger/` | State, decisions, governance, lessons, agent runs, handoffs, reviews (the trace `ledger/trace.jsonl` is git-ignored) |
| `.github/workflows/` | CI |
