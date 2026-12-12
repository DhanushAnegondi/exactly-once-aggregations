# exactly-once-aggregations: live Coinbase trades into 1-minute bars, exactly once through crashes, with a batch correction

`exactly-once-aggregations` turns live Coinbase Exchange trades into per-product 1-minute bars in Postgres, through
Kafka 4 and PyFlink, and uses a Spark batch job to correct what arrived too late for the stream.

Measured on real trades on 2026-12-12, on one laptop:

- **Chaos x20:** 20 forced crashes (7 TaskManager, 7 broker, 6 serve) during a replay of 28,332 captured live trades
  left 0 duplicate and 0 missing windows of 228; Spark agreed, 228 = 228 ([chaos](docs/evidence/M3.1/chaos/README.md)).
- **Live correction:** a 2-hour ingest gap pushed 63,045 trades past the 10-minute lateness bound. Spark restated 545
  windows; then stream equalled batch, 878 = 878 windows, 0 diffs ([live run](docs/evidence/M3.1/live/README.md)).
- **REST oracle:** an independent Coinbase REST comparator matched 931/931 minute rows after the Spark correction (before
  it, the same oracle exited 1), including rows filled by REST backfill ([live run](docs/evidence/M3.1/live/README.md)), and 121/121 on websocket-only input, 10:34-10:55
  ([M3.2 report](docs/evidence/M3.2/report.md)).
- **Freshness:** p99 41.5 s from window end to row in Postgres, against a 45 s target (live, 30 s checkpoints)
  ([live run](docs/evidence/M3.1/live/README.md)).
- **Drills T1-T5:** each ended PASS, T2 and T3 under criteria changed after void or failed runs. The final governor gate
  confirmed each PASS; its verdict was SEND-BACK (narrow), then ACCEPT-WITH-LIMITS after the lead's fixes, not rerun.
  T2's epoch check read ids that were not the running job's producers; R4, R7, R8 and R9 stay open
  ([drills](docs/evidence/M3.1/drills/README.md), [governance.md](ledger/governance.md), Final gate, [Limits](#limits)).

Run it with `make up`, `make job` and `docker compose --profile app up -d ingest serve watch` ([Run it](#run-it)).

The path: websocket, a transactional Python producer, Kafka `trades`, a PyFlink event-time window with a two-phase-commit
Kafka sink, then a Python consumer (`serve`) that writes rows and Kafka offsets in one Postgres transaction. Each bar
holds trade count, volume, notional, open, high, low and close for 6 USD products. Spark recomputes a day from the
archived `trades` topic.

It follows the DE Proving Ground spec de-05 (private, not in this repository), cut down as described in
[PLAN.md](PLAN.md) and [design.md](docs/design.md) section 12. Its targets, in our words, are the rows of
[Spec targets](#spec-targets-and-measured-results) and [Failure coverage](#failure-coverage-and-results);
[Not built](#not-built) lists what was cut.

## Caveats

Read these before the numbers.

- **The chaos proof ran on a replay, not on the live feed.** Runs A and B replayed a 40-minute slice of the live
  capture (10:34 to 11:14 UTC, all websocket trades). Only run C (T6, T7) used live ingest
  ([chaos](docs/evidence/M3.1/chaos/README.md)).
- **The live day missed "under 0.1% daily difference before correction".** The outage left 545 of the 878 windows in
  scope short or missing until the correction: 62.1% (computed), all correction kinds, 0 bug kinds. No outage-free live
  day was measured ([live run](docs/evidence/M3.1/live/README.md), section 2).
- **The 30 s point on the latency curve is one draw; the live margin is 45 - 41.5 = 3.5 s, not 45 - 30.8 = 14.2 s.** Windows end every 60 s,
  a whole multiple of the checkpoint interval, so every window met the next checkpoint at the same phase (inferred): one
  sample, not the 0-to-interval range the design formula covers ([gate review](ledger/reviews/M3.1-gate.md), L1). The
  60 s interval fails the target, as the design predicted, so 30 s stays the default.
- **Drills pass with qualifiers.** T1 used a different injection. T2 passes by self-cancel, not a
  `ProducerFencedException` ([D-010](ledger/decisions.md)). T3 ran void twice, then passed once the trigger waited for
  an open transaction ([D-011](ledger/decisions.md)); its expiry is inferred, not read. The re-gate (BLOCK) came before
  these runs; only the final governor gate checked them. T11 (Postgres crash) and T13 (Spark crash) have no drill run.
  Detail in [Failure coverage](#failure-coverage-and-results); open findings in [Limits](#limits).
- **The live correction used `--cutoff`, which skips the Spark job's own watermark gate.** The operator read the Flink
  watermark by hand and saved it ([cutoff.txt](docs/evidence/M3.1/live/cutoff.txt)): a valid read, but the gate was
  operator discipline ([gate review](ledger/reviews/M3.1-gate.md), L3).
- **CI covers code, not the live stack.** It runs no Flink job, Spark job, chaos or drill; those ran locally and are
  recorded as evidence ([Tests and checks](#tests-and-checks)).
- **Everything ran on one machine.** Local Docker, one TaskManager, one Kafka broker, keyless public Coinbase
  endpoints, no cloud. Timings are laptop timings.

Known issues, all open:

| Issue | Effect | Workaround |
|---|---|---|
| TaskManager dies with `OutOfMemoryError: Metaspace` after many job submissions in one container | The first 5 s latency run served 0 windows and was voided ([latency](docs/evidence/M3.1/latency/README.md)) | Restart the TaskManager before each drill or interval run; record any exit 239 ([L-013](ledger/lessons.md)). Live runs submit once |
| One failed checkpoint per job, cause not read | One in each of the four latency jobs; the live job's came 2 s after submit ("Not all required tasks are currently running") | None needed so far ([gate review](ledger/reviews/M3.1-gate.md), L7) |
| `freshness_s` warns on a quiet product | DOGE had no trades at 10:41 and 10:42; the warn fired at 189.9 s | Read it as "no trades" ([gate review](ledger/reviews/M3.1-gate.md), L6) |
| A Flink REST metric read can be stale | The first T1 run read the same watermark twice and was voided | Read twice; `drill.py` does ([L-014](ledger/lessons.md)) |
| `compose up` of a profile service without `--no-deps` recreates the jobmanager | The first T2 run lost the running job | Always `--no-deps` next to a live job ([L-014](ledger/lessons.md)) |

## Demo

[scripts/demo.sh](scripts/demo.sh) runs on the live stack and can be rerun; it restarts the TaskManager on purpose. Its
six steps print the job state, the newest minute and its hour, a TaskManager kill and its recovery, the
[REST oracle](scripts/rest_oracle.py) over the last 10 final minutes (ending at least 10 minutes before the watermark),
the `dqkit` exit code and the latest obskit metrics. It exits non-zero if the oracle or dqkit does.

The captured run ([transcript.md](docs/demo/transcript.md), 2026-12-12 21:31:41 to 21:42:19 UTC, revision `41d7f8d`;
`demo.sh` was uncommitted then and committed unchanged) took 10 min 38 s and exited 0. About 9 min 44 s of it (watermark
21:32:16 to 21:42:00) was step 4 waiting for 20 minutes of final history, because the job had been restarted at
21:21:47 after the drills. Excerpt:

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

Also in the transcript: the newest minute, 21:30 UTC, has 6 rows (BTC-USD 1,311 trades; its hour in `serve.agg_1h`,
5,477). RUNNING was reported at 52.5 s, once the completed checkpoint count rose from 20 to 21, with one new job exception,
against a 2 min target. The REST range includes 21:31 and all 60 product-minute rows matched; the capture does not identify the
restore checkpoint or the replay of any single minute. dq ran 7 checks, 0 rows each. `stuck_records` is an offset gap.

[whiteboard.html](docs/demo/whiteboard.html) walks through the captured evidence in 11 steps, each naming its evidence
file ([whiteboard.json](docs/demo/whiteboard.json)). Open it from a clone; GitHub does not render it. A local
screenshot was taken at 390 px; no browser log is saved, so console and overflow checks are not evidenced.

## Architecture

![As-built stack: the Coinbase Exchange feed (websocket and REST) feeds ingest, one Kafka transaction per 250 ms flush, into Kafka trades with 6 partitions; the PyFlink 2.3.1 job with RocksDB state and a 30 s checkpoint to the flink-state volume writes agg_1m and trades_late, 1 partition each, through a two-phase commit; serve reads agg_1m read_committed and does a guarded upsert into PostgreSQL 17.12 (serve.agg_1m, agg_1h and agg_1d views, ops tables); the Spark batch oracle reads trades read_committed, reads the Flink watermark over REST and batch-upserts corrections; obskit watch polls every 10 s, writes ops.metric and ops.alert and posts to a webhook once with no retry; dqkit runs dq/checks/*.sql; GitHub Actions runs uv sync, ruff check, ruff format check, unit and integration tests against postgres:17.12 and apache/kafka:4.4.0 services](docs/figures/stack.png)

The as-built stack. Every label traces to a line of code or compose in [CAPTIONS.md](docs/figures/CAPTIONS.md).
Source: [stack.html](docs/figures/stack.html), generator [g_stack.py](docs/figures/src/g_stack.py).

| Module | Lines | Owns |
|---|---|---|
| [`src/streamagg/ingest.py`](src/streamagg/ingest.py) | 455 | Websocket, REST gap fill, transactional producer, tail rebuild, capture and replay |
| [`src/streamagg/flink_job.py`](src/streamagg/flink_job.py) | 111 | Watermarks, 1-minute windows, 10 min allowed lateness, late side output, two EXACTLY_ONCE sinks |
| [`src/streamagg/serve.py`](src/streamagg/serve.py) | 188 | `read_committed` consumer; batch collapse, guarded upsert and offset compare-and-set in one transaction |
| [`src/streamagg/spark_oracle.py`](src/streamagg/spark_oracle.py) | 353 | Day recompute from `trades`, diff with `serve.agg_1m`, one-transaction correction |
| [`src/streamagg/trade.py`](src/streamagg/trade.py) | 216 | Trade and aggregate contract, frozen product-to-partition table, the one fold Flink and the tests share |
| [`src/streamagg/timing.py`](src/streamagg/timing.py) | 2 | The allowed lateness constant |
| [`src/obskit/`](src/obskit/) | 615 in 5 nonempty Python modules | Flink REST, Kafka and Postgres probes, alert rules, the `watch` loop |
| [`src/dqkit/`](src/dqkit/) | 96 in 2 nonempty Python modules | Runs `dq/checks/*.sql`; a returned row is a violation |
| [`sql/001_init.sql`](sql/001_init.sql) | 104 | `serve` and `ops` schemas, tables, views |
| [`scripts/`](scripts/) | 1,163 in 5 Python files (excludes the 33-line `setup_agents.sh`) | Chaos and drill harness, REST oracle, Kafka source count, Flink smoke test |

Line counts are `wc -l` at commit `b869193`.

## Data

| Source | What | Notes |
|---|---|---|
| Coinbase Exchange websocket, `matches` and `heartbeat` ([C1-C3](docs/sources/coinbase.md)) | One `match` per trade; one heartbeat per product per second with `last_trade_id` | No key. `matches` can drop messages; the docs advise fetching missed trades from REST ([C2](docs/sources/coinbase.md)) |
| Coinbase Exchange REST `GET /products/{id}/trades` ([C6](docs/sources/coinbase.md)) | Trades newest first, up to 1000 per page, cursor `after` | Gap fill and the oracle. Public limit 10 requests/s per IP ([C5](docs/sources/coinbase.md)); the design keeps to 8 or fewer |

Products, one `trades` partition each, frozen ([interfaces.md](docs/interfaces.md)): BTC-USD 0, ETH-USD 1, SOL-USD 2,
XRP-USD 3, DOGE-USD 4, LTC-USD 5. A trade record keeps `product_id`, `trade_id`, `price` and `size` (decimal strings as
sent), `time` (event time, microseconds), `received_at` (ingest wall clock) and `src` (`ws`, `rest` or `replay`). Order
ids and side are dropped; there is no personal data ([design.md](docs/design.md), section 2).

| Dataset | One row or record per | Key, version |
|---|---|---|
| Kafka `trades` | trade | Kafka key `product_id`; logical id `(product_id, trade_id)`; per product the ids rise by exactly 1 |
| Kafka `trades_late` | trade that reached Flink after the watermark passed its window end + 10 min | none |
| Kafka `agg_1m` | fire of one window | No Kafka key; logical key `(product_id, window_start)`, version `trade_count` |
| `serve.agg_1m` | product and minute with at least one trade | `(product_id, window_start)`, version `trade_count` |
| `serve.agg_1h`, `serve.agg_1d` | product and UTC hour or day | views over `serve.agg_1m` |
| `ops.consumer_offset` | topic and partition | holds `next_offset` |
| `ops.recon_run`, `ops.recon_diff` | correction run; diffed window | `run_id` = ISO day + first 16 hex characters of SHA-256 over the canonical recomputed rows |

Grain and keys: [design.md](docs/design.md), section 3. Before the build the design recorded (section 2, 2026-12-12
around 07:35 UTC; raw sample not preserved): 12.8 trades/s over all 6 products (1,154 websocket matches in 90 s); trades
per minute from the last 1000 REST trades each, BTC 1,291, ETH 94, SOL 54, LTC 53, XRP 33, DOGE 3.7; arrival lag
`received_at - time` p50 0.051 s, p99 0.096 s, max 0.190 s (includes clock skew); 0 of 1,154 trades back in time within
a product and 0 id gaps.

On the live day, at 11:14:51 UTC, `trades` partitions 0 to 5 had end offsets 85,640 / 14,246 / 9,387 / 6,477 / 533 /
5,086 ([kafka-offsets-before.txt](docs/evidence/M3.1/live/kafka-offsets-before.txt)). BTC was 70.6% of the total
(85,640 of 121,369, computed; the total includes control records). DOGE averaged roughly one trade every 16 s in the
pre-build sample, which is why idle partitions matter for the watermark.

## How it works, in figures

![Four hops, each with one invariant and one commit unit: Coinbase websocket to Kafka trades by ingest, no gap and no repeat in each product's trade_ids, one Kafka transaction per 250 ms flush; trades to agg_1m and trades_late by the Flink job, records visible only after the checkpoint completes, one checkpoint every 30 s; agg_1m to serve.agg_1m by serve, the table folds agg_1m up to next_offset with the highest trade_count winning, one Postgres transaction per batch; trades to serve.agg_1m by the Spark oracle, corrected windows equal the recompute and bug diffs are paged, not applied, one transaction per --apply run](docs/figures/fig-1-hops.png)

Exactly once, hop by hop. Progress markers differ: ingest rebuilds its committed tail from Kafka on start; Flink's is
the checkpoint; serve's is `next_offset` and Spark's is the `run_id` row, each in the same transaction as its rows.

![Sequence: the KafkaSink's transaction has been open since checkpoint N-1 and its records are invisible to read_committed; the JobManager triggers checkpoint N, the KafkaSource snapshots offsets and sends barrier N, the window operator snapshots state and forwards the barrier, the sink flushes and pre-commits and acks; after checkpoint N completes the sink commits, records become visible, and serve polls them with read_committed](docs/figures/fig-2-checkpoint-2pc.png)

Barrier and two-phase commit. The sink commits after checkpoint completion; records then become eligible for committed
reads, subject to the partition's last stable offset.

![A 1-minute window ending at W, by trade time: while the watermark is below W a trade joins the window; between W and W + 10 min it re-fires the window; at or past W + 10 min the window state is gone and the trade goes to the trades_late side output; the watermark is per partition, max event time minus 2 s; the minimum over active partitions, and a partition idle for 10 s is not waited for](docs/figures/fig-3-event-time.png)

Event time and lateness. An accepted late trade fires its window again with a higher `trade_count`. On the millisecond
axis the first firing is at the window's last included timestamp (exclusive end minus 1 ms) and cleanup at that
timestamp plus 600,000 ms; later trades go to the side output and wait for the Spark correction.

![The serve transaction: an advisory lock taken once at start (a second serve is skipped); consume up to 500 records from agg_1m read_committed; inside one conn.transaction, collapse the batch so the highest trade_count wins, a guarded upsert that only replaces a stored row when excluded.trade_count is greater, and an offset compare-and-set on next_offset; a zero-row offset update means fenced, rollback and exit 75; commit writes serve.agg_1m and ops.consumer_offset together](docs/figures/fig-4-serve-txn.png)

The serve transaction. Rows and the next offset commit together, so a crash between them leaves nothing, and a replayed
older fire cannot move a row back.

![Late path and Spark correction: trades_late is Flink's side output and the operator picks day D from it; spark_oracle.py --day D runs a gate (watermark past cutoff, serve caught up, retention intact, refused with exit 2 or 3), a recompute of trades to the end offsets read_committed, a full-join diff with serve.agg_1m that gives one kind per window, and, only with --apply, one transaction keyed by run_id that upserts missing_in_stream and stream_behind; stream_ahead, value_mismatch and extra_in_stream are bugs, paged and never applied; tables written are serve.agg_1m, ops.recon_run, ops.recon_diff and ops.alert; a rerun with the same rows is a no-op](docs/figures/fig-5-late-correction.png)

Late path and Spark correction. Only the two correction kinds are written; a rerun over the same trades produces the
same `run_id` and changes nothing. Sources: [CAPTIONS.md](docs/figures/CAPTIONS.md), [src/](docs/figures/src/).

## API ingestion: good practice, no silent loss

The Coinbase docs say `matches` can drop messages and that a client should track the last trade id and fetch what it
missed from REST ([C2](docs/sources/coinbase.md)). Ingest is built around that sentence. Code is in
[ingest.py](src/streamagg/ingest.py); tests in [test_ingest.py](tests/unit/test_ingest.py) unless marked.

| Practice | Function | What proves it |
|---|---|---|
| Per product, `trade_id` is the cursor; a trade at or below the last id is skipped | `handle` | `test_ids_at_or_below_the_committed_tail_are_skipped`, `test_second_trade_of_an_open_batch_is_neither_refetched_nor_repeated` |
| A match that jumps an id triggers a REST fill of the gap first | `handle`, `fetch` | `test_match_gap_is_filled_from_rest_before_the_match` |
| A heartbeat whose `last_trade_id` is ahead triggers a fill, even with no match | `handle` | `test_heartbeat_gap_is_filled_through_last_trade_id` |
| A fill must return exactly the missing ids, ascending; a short answer is retried, then ingest exits | `fetch` | `test_fill_pages_newest_first_and_returns_ascending_exact_range`, `test_fill_retries_a_short_answer`, `test_fill_that_stays_short_stops_ingest`. Live, run C: a short ETH fill made ingest exit; compose restarted it and the fill completed 27 s later ([chaos](docs/evidence/M3.1/chaos/README.md)) |
| Transactional producer (`streamagg-ingest`): it tries to flush a nonempty batch every 250 ms and splits at 50,000 records per transaction. Pending ids advance on accept; restart rebuilds the committed tail from Kafka | `commit`, `live` | `test_failed_commit_raises_and_captures_nothing`, `test_fenced_producer_commit_raises` (integration). Transactional, not only idempotent: [D-003](ledger/decisions.md) |
| On start, `init_transactions()` aborts the dead instance's open transaction, then the last id is rebuilt from each partition's `read_committed` tail | `start` | `test_restart_aborts_the_dead_transaction_and_resumes_contiguous` ([integration](tests/integration/test_ingest.py)); live: T6 |
| A cold start seeds from the websocket `last_match` and never produces it | `handle` | `test_cold_start_last_match_seeds_and_is_not_produced` |
| A long fill commits in chunks so it cannot overflow the producer queue | `commit` | `test_a_batch_over_the_transaction_cap_commits_in_chunks` (`5c38ecb`). Live: the refill wrote 79,335 REST trades in 08:24-11:05 (sum of `src=rest` in [src-0824-1105Z.txt](docs/evidence/M3.1/live/src-0824-1105Z.txt)) |
| Event time, never wall clock: the Kafka timestamp is the trade `time` floored to ms; the Flink job fails on a mismatch | `commit`; `ParseTrade` in [flink_job.py](src/streamagg/flink_job.py) | `test_commit_writes_frozen_partition_event_time_then_capture` |
| Gap and heartbeat age are reported synchronously (2 s connect, 1 s statement timeout); Postgres errors are caught and it reconnects next call | `heartbeat_gap`, `_reporter` | `test_each_heartbeat_reports_the_gap_before_the_fill_and_zero_when_none`, `test_reporter_never_raises_when_postgres_is_down_and_retries_on_the_next_call` (`7ecfba0`) |
| Each committed chunk is appended to a gzip capture after the Kafka commit, so a crash between them can leave capture rows missing. Replay needs contiguous ids and an empty topic | `commit`, `replay` | `test_replay_refuses_a_capture_with_an_id_gap`, `test_replay_refuses_a_non_empty_topic` (integration) |

On the live day every `trades` partition held contiguous ids with no id twice over 08:24-11:05 (BTC 72,218 trades, ids
1183442272 to 1183514489), and the REST oracle's count and id span per product matched Kafka exactly
([live run](docs/evidence/M3.1/live/README.md), section 3).

## Spec targets and measured results

Environment: local Docker, `apache/kafka:4.4.0` (one KRaft node), Flink 2.3.1 with PyFlink (one TaskManager),
`postgres:17.12`, Spark 4.0.5 local[4], one laptop. Targets: [design.md](docs/design.md) section 2, [PLAN.md](PLAN.md).

| Target | Measured | Verdict | Evidence |
|---|---|---|---|
| Freshness p99 < 45 s, window end to row in `serve.agg_1m` | Live, 30 s interval: p99 41.5 s, p50 11.3 s, 228 windows over 39 minute starts (10:34-11:12), 0 at or over 45 s. After the correction: p99 41.6 s over 264 windows | pass, thin margin ([Caveats](#caveats)) | [live run](docs/evidence/M3.1/live/README.md) |
| Latency curve at 5, 10, 30, 60 s intervals | p99 16.9, 21.0, 30.8, 61.3 s; predicted 19.0, 23.9, 43.7, 73.4 s. 15-minute websocket replay, 81 rows over 14 minute starts each | 60 s fails, as predicted; 30 s is one draw ([Caveats](#caveats)) | [latency](docs/evidence/M3.1/latency/README.md), [latency.png](docs/evidence/M3.1/latency/latency.png) |
| Recovery after a TaskManager loss < 2 min | Run A: 31.2 to 56.5 s (median 51.3). Run B (T8): 21.2 to 56.4 s (median 46.3), 20 of 20. Kill to RUNNING plus a new completed checkpoint | pass | [chaos](docs/evidence/M3.1/chaos/README.md), [recovery-and-rest.txt](docs/evidence/M3.1/chaos/recovery-and-rest.txt) |
| 0 duplicate, 0 missing after 20 forced failures | Run A: 20 of 20 kills, 228 windows, 0 on every diff kind, `serve_version_conflict` 0, Spark 228 = 228 | pass | [chaos-x20-summary.txt](docs/evidence/M3.1/chaos/chaos-x20-summary.txt) |
| Stream = batch after correction | Dry rerun after apply: 878 = 878 windows, 0 diffs, exit 0. Apply rerun: same `run_id`, `applied=False` | pass | [live run](docs/evidence/M3.1/live/README.md), section 2 |
| < 0.1% daily diff before correction | Live day: see [Caveats](#caveats). Runs A, B (40-minute replays) and C (short live run): 0 diffs in each checked scope. No full day measured | not met on the live day | [live run](docs/evidence/M3.1/live/README.md), [chaos](docs/evidence/M3.1/chaos/README.md) |
| Independent oracle agrees with `serve.agg_1m` | 10:34-10:55: 121 = 121 rows. 08:24-11:05 after the correction: 931 = 931 rows. Both 0 diffs, 0 gaps | pass | [M3.2 report](docs/evidence/M3.2/report.md), [live run](docs/evidence/M3.1/live/README.md), section 3 |
| dq checks return no rows | Before the correction: exit 1, `trade_id_gap` 5 rows, one per short product at the first window after the hole. After: exit 0, 7 checks, 0 rows | pass after correction | [dq-before.txt](docs/evidence/M3.1/live/dq-before.txt), [dq-after.txt](docs/evidence/M3.1/live/dq-after.txt) |
| Checkpoints keep up | Live job: 94 completed, 1 failed (at submit), duration p50 70 ms, p99 4,261 ms; `/exceptions` 0 entries | pass | [live run](docs/evidence/M3.1/live/README.md), section 1 |
| Drills for the spec's failure table | T1 to T5 each end with a PASS verdict line; qualifiers in [Failure coverage](#failure-coverage-and-results) | pass, confirmed by the final governor gate; open findings in [Limits](#limits) | [drills](docs/evidence/M3.1/drills/README.md) |
| CI on GitHub | Green at M2.2 (runs 48956411504 and 48956617768: 95 unit, 57 integration) and run [49036542938](https://github.com/DhanushAnegondi/exactly-once-aggregations/actions/runs/49036542938) on `1652f7c`, covering all code | met |  [M2.2 review](ledger/reviews/M2.2-review.md) |

The definition of done in [PLAN.md](PLAN.md): items 2 to 9 are met as the rows above show, the item 4 drills with the
qualifiers in [Caveats](#caveats). Trades live only in Kafka and the gzip captures under `data/`, never in a database;
the latency curve covers window-end freshness, one run per interval; `watch` ran through the live day
([snapshot-before.txt](docs/evidence/M3.1/live/snapshot-before.txt)); the oracle review used a fallback model ([How it
was built](#how-it-was-built)); this file has a captured [Demo](#demo). Item 1 is partly met as written: `make up`
starts Kafka, the JobManager, the TaskManager and Postgres, then migrates and creates topics; `make job` and the `app`
profile start processing separately ([Makefile](Makefile)).

## Failure coverage and results

The design lists 13 failures ([design.md](docs/design.md), section 10). Runs A and B check results with the
aggregate-topic fold, the Python capture oracle and the Spark diff; run C with the capture oracle and Spark, plus the
Kafka source count, dq checks and a REST sample. Drill checks vary by failure mode.

Chaos x20 (run A, seed 1, 43 min 44 s): broker kills recovered in 15.6 to 21.3 s, serve kills in 1.2 to 1.5 s; 28,332
rows read, 0 duplicate keys, Spark exit 0 ([chaos-x20-summary.txt](docs/evidence/M3.1/chaos/chaos-x20-summary.txt)).
The fold check's two negative controls (`next_offset` one short; one `trade_count` raised by 1) each exit 1
([chaos-x20-agg-fold.txt](docs/evidence/M3.1/chaos/chaos-x20-agg-fold.txt)).

Drills T1 to T5 replay a 15-minute slice (10:34 to 10:49 UTC, 8,851 websocket trades) through `drill.py`, each after a
TaskManager restart. Rows show each final run; earlier void or failed runs are in
[drills](docs/evidence/M3.1/drills/README.md), and each harness fix has a RED file before its GREEN.

| # | Failure | What must hold | Run and result | Verdict |
|---|---|---|---|---|
| T1 | Idle partition | Active products keep firing; watermark lag < 60 s; held products re-fire | `watermark_advance_ms=76839`, lag 12.4 s and 8.8 s, 0 on every diff kind; held DOGE re-fires 12, LTC 263 ([verdict](docs/evidence/M3.1/drills/t1-rerun-verdict.txt), [fires](docs/evidence/M3.1/drills/t1-rerun-agg-fires.txt)) | pass; DOGE and LTC held for the whole replay, not stopped for 3 min and resumed |
| T2 | Zombie TaskManager | Job runs on the standby; the zombie writes nothing after unpause, silenced by self-cancel or Kafka fencing (D-010); 0 dup, 0 missing | `zombie_silenced_by=self_cancel fenced_log_lines=0`, 0 on every diff kind; the old TaskManager cancelled its tasks at 20:44:28 on its JobManager heartbeat timeout. Epoch +1 on ids that were not the job's producers (R4) ([verdict](docs/evidence/M3.1/drills/t2-r3-verdict.txt)) | pass per D-010. Standby placement is shown in the stage A run, not the final one. Earlier runs: void, FAIL, 3 of 4 items |
| T3 | Transaction timeout | Paused while `agg_1m` holds an open transaction (D-011); 180 s pause vs 60 s and 900 s timeouts; nothing lost outside the pending range | `--param 60000`: `case=expiry pending=['streamagg-agg1m-0-4'] down_ms=180000 timeout_ms=60000 lost_outside_pending_interval=0` ([verdict](docs/evidence/M3.1/drills/t3-open-60000-verdict.txt)). `--param 900000`: `case=no_expiry`, same pending id ([verdict](docs/evidence/M3.1/drills/t3-open-900000-verdict.txt)). Both 0 on every diff kind. The case label comes from configured durations; broker expiry and replay are inferred | pass per D-011. The two earlier runs were void (no pending transaction caught) |
| T4 | Late burst | Held 20 min: trades in `trades_late`, correction, check exits 0. Held 5 min: re-fires only | `--param 1200`: `trades_late=6 oracle_check_exit=0` (6 derived by hand); three DOGE windows missing before apply, then 81 of 81, 0 diffs ([verdict](docs/evidence/M3.1/drills/t4-1200-verdict.txt)). `--param 300`: `trades_late=0`, 81 of 81, 0 diffs ([verdict](docs/evidence/M3.1/drills/t4-300-verdict.txt)) | pass; day boundary untested (R9); 300 s re-fire count not read from `agg_1m` |
| T5 | Redeploy breaks state | Operator uids restore state; removing `sink-trades-late` fails until `--allowNonRestoredState`; conflicts 0 | Drill: 0 on every diff kind, `serve_version_conflict=0` ([verdict](docs/evidence/M3.1/drills/t5-drill-verdict.txt)). [Variants](docs/evidence/M3.1/drills/t5_variants.py) after the R5 fix: `reordered_restored=True`, `conflicts=0 removed_refused=True removed_allowed=True`; without the flag, `Cannot map checkpoint/savepoint state` (submit exit 31) ([verdict](docs/evidence/M3.1/drills/t5-variants-r5-verdict.txt)) | pass. The first variants run crashed in the harness; `count_drops` never seen failing (R8) |
| T6 | Ingest crash x5 | Ids contiguous, `src='rest'` > 0, no id twice | Run C, live, 5 SIGKILLs: 12,671 trades, 12,671 distinct, max - min + 1 = n in all 6 products; 5,126 from REST; 33 fills; REST oracle 67 = 67 rows; dq 0 rows ([verify](docs/evidence/M3.1/chaos/t6-t7-verify-summary.txt), [Kafka count](docs/evidence/M3.1/chaos/t6-t7-kafka-src-count.txt), [ingest events](docs/evidence/M3.1/chaos/t6-t7-ingest-events.txt), [REST oracle](docs/evidence/M3.1/chaos/t6-t7-rest-oracle.txt), [dq](docs/evidence/M3.1/chaos/t6-t7-dq.txt)) | pass |
| T7 | Broker down 60 s | Flink restores, ingest restarts and fills; 0 dup, 0 missing | Run C: broker down 13:16:07.5 to 13:17:07.9; Flink RUNNING again 13:17:15.46; ingest filled 1,222 trades at 13:17:30 | pass |
| T8 | TaskManager kill x20 | Restart < 2 min; 0 dup, 0 missing | Run B: 20 of 20 recovered; 228 windows, 0 on every kind; Spark exit 0 ([summary](docs/evidence/M3.1/chaos/t8-t9-summary.txt)) | pass |
| T9 | Serve kill x20 | `serve.agg_1m` equals the fold of `agg_1m`; offsets match | Run B: 20 of 20 recovered in 1.2 to 1.6 s; 228 records fold to 228 rows, 0 differ; `next_offset` 266 = last data offset 265 + 1. Rollback: `test_failure_between_upsert_and_offset_leaves_nothing_and_restart_resumes` ([test_serve.py](tests/integration/test_serve.py)) | pass |
| T10 | Second serve | The advisory lock fails and it exits non-zero; the offset compare-and-set still fences a zombie | First run exit 0, a defect ([capture](docs/evidence/M3.1/chaos/t10-second-serve.txt)); fixed in `ce78e2f` (`test_main_exit_codes`, [test_serve.py](tests/unit/test_serve.py)); rerun exit 69, first serve kept running ([rerun](docs/evidence/M3.1/drills/t10-rerun.txt)). Fencing: `test_zero_row_offset_update_rolls_back_the_upsert_and_raises` ([integration](tests/integration/test_serve.py)) | pass after the fix |
| T11 | Postgres crash | Serve restarts; lag alert fires then clears; 0 dup, 0 missing | none | not run |
| T12 | Websocket drops a match | The heartbeat triggers a REST fill; output contiguous | `test_heartbeat_gap_is_filled_through_last_trade_id`, `test_match_gap_is_filled_from_rest_before_the_match` ([test_ingest.py](tests/unit/test_ingest.py)) | pass (unit) |
| T13 | Spark crash mid-write | No `recon_run` row; rerun applies once | No kill drill. `test_day_recompute_equals_fold_applies_once_and_picks_up_a_late_trade`; a failed run writes nothing: `test_an_unrepresentable_record_fails_the_run_and_writes_nothing` ([test_oracle_spark.py](tests/spark/test_oracle_spark.py)) | partly covered |

Broker kills in run A restart at once; only run C holds the broker down for 60 s. Recovery is measured to a new
completed checkpoint, so it includes up to one 30 s interval.

## Why the results can be trusted

- **An independent oracle.** Neon (Gemini) wrote [rest_oracle.py](scripts/rest_oracle.py) from the Coinbase source
  card and the interface contract only; it imports nothing from `streamagg`, buckets REST trades by UTC minute in
  `Decimal` and compares all 9 columns. The fact-checker confirmed the imports and left "the logic is not shared"
  unverified ([M3.2-fact-check.md](ledger/reviews/M3.2-fact-check.md)).
- **No shared data path in M3.2.** All 13,173 trades in 10:34-10:55 reached the pipeline over the websocket
  (`src='ws'`); the oracle reads REST. Neon's first run (10:25-10:30, 27/27) compared REST with REST refill rows, so it
  is not kept ([report](docs/evidence/M3.2/report.md), [M3.2-refute.md](ledger/reviews/M3.2-refute.md)).
- **A negative control flipped from 1 to 0.** Over 09:00-10:20 the oracle exited 1 with 372 minutes only in REST (460
  REST rows, 88 served); after the correction, exit 0 with 460 = 460
  ([control-after](docs/evidence/M3.1/live/rest-oracle-0900-1020Z-control-after.txt)). A live 0.5 s bucket shift gave 9
  differing rows, and 4 of 4 comparator mutants one differing column each.
- **A hand-check.** DOGE-USD 10:43 from 4 raw REST trades: volume 13327.7, notional 635.15462, OHLC 0.04764 / 0.04766
  / 0.04764 / 0.04766. Hand, oracle and serve agree ([report](docs/evidence/M3.2/report.md)).
- **A second batch oracle.** Spark recomputes every window with its own code: 228 = 228 in runs A and B, 79 = 79 in run
  C, 878 = 878 after the live correction; its tests pin one hand-computed minute ([design.md](docs/design.md), section 6).
- **Every late trade is accounted for.** The correction's per-product deltas sum to 63,045 and equal the `trades_late`
  counts ([trades-late-count.txt](docs/evidence/M3.1/live/trades-late-count.txt),
  [interval-diff.txt](docs/evidence/M3.1/live/interval-diff.txt)).
- **The gates were seen failing.** AT_LEAST_ONCE instead of EXACTLY_ONCE failed gate 1 with `assert 2 < 2`
  ([mutation-at-least-once.txt](docs/evidence/M1.4/mutation-at-least-once.txt)); lateness 0 failed gate 3
  ([mutation-gate3-lateness-0.txt](docs/evidence/M1.4/mutation-gate3-lateness-0.txt)); the harness killed 23 of 23
  mutants ([mutants.txt](docs/evidence/M2.1/mutants.txt)).
- **The Kafka behavior the drills lean on was tested on the real broker.** The fencing and timeout-abort tests passed
  against `apache/kafka:4.4.0` (2 passed in 27.90 s) and each fails on a mutant
  ([kafka-semantics.txt](docs/evidence/M3.1/drills/kafka-semantics.txt)). They prove what the broker does, not that
  Flink's sink hits that path in T2 or T3.
- **Void runs are reported as void,** and each fix added a failure condition and a test. The gate reviewer (Fable)
  re-derived freshness, the trade deltas, the latency CSVs, the chaos logs and the checkpoint counts and found them
  equal ([gate review](ledger/reviews/M3.1-gate.md), spot checks 1-8).

## Design, with numbers

Design: [docs/design.md](docs/design.md). Contract: [docs/interfaces.md](docs/interfaces.md). Rulings:
[decisions.md](ledger/decisions.md), [M0.3-rulings.md](ledger/reviews/M0.3-rulings.md). "Inferred" marks a design
estimate, not a measurement.

| Choice | Evidence | Source |
|---|---|---|
| PyFlink with a 2PC Kafka sink and a Python serve, not Spark Structured Streaming or a plain Python consumer | All three arms are design estimates. The plain consumer is cheaper (0.15 GB RAM against 3.1 GB, inferred) but cannot show barriers, RocksDB, 2PC, fencing or watermarks. Spark: same estimated cost, a sink needing idempotent or transactional handling keyed by batch ID, late data dependent on the watermark and query | [design.md](docs/design.md), section 8 |
| Ingest producer is transactional, not only idempotent | Idempotence holds within one producer session; a batch in flight at a crash could land after the restart read the tail, and the REST fill would write those ids again. Cost: up to 4 commits/s at the 250 ms cadence | [D-003](ledger/decisions.md) |
| `trade_count` is the row version | A window's trade set only grows, so the count rises strictly per fire and orders a Spark correction above a stream fire. A fire counter was unverified on PyFlink's aggregate path | [D-004](ledger/decisions.md) |
| 10 min allowed lateness is a configured allowance, not a percentile | Feed lateness is under 0.2 s. Lateness is judged against the watermark, not the wall clock, so a long outage can produce late records when other products advance the watermark; the live outage of about 2 h did | [design.md](docs/design.md), section 5 |
| Watermark: 2 s bound, 10 s idleness | 2 s is about 10.5x the measured max arrival lag (0.190 s). Without idleness, DOGE's partition would hold the merged watermark back | [design.md](docs/design.md), section 5 |
| 30 s checkpoint interval | Predicted p99 about 14 + 0.99 x interval; measured values in [Spec targets](#spec-targets-and-measured-results) | [design.md](docs/design.md), section 5 |
| Sink `transaction.timeout.ms=900000`, the broker's maximum | 3.75x the bound the Flink docs ask for (checkpoint timeout 2 min + max restart 2 min) | [design.md](docs/design.md), section 4 |
| `agg_1m` and `trades_late` on 1 partition | About 6 rows a minute; one partition keeps serve's offset logic trivial. Reverse at more than 1k rows/s | [D-006](ledger/decisions.md) |
| Hourly and daily figures are views | They cannot drift from the 1-minute table; `serve.agg_1m` itself holds at most 6 x 1,440 = 8,640 rows a day (inferred) | [design.md](docs/design.md), sections 1-2 |
| Exact money | Decimal strings in JSON, `Decimal` in Flink, `numeric` in Postgres, `DecimalType(18,8)` in Spark; `scale_overflow` guards the scales | [design.md](docs/design.md), section 6 |
| `retention.ms=-1` on the three provisioned topics | Records carry event-time timestamps, so a replayed capture would expire on landing under a time limit. About 0.22 GB a day at 12.8 trades/s (inferred) | [design.md](docs/design.md), section 2 |
| A third process, `watch`, runs obskit | Observability keeps running when serve is down | [D-005](ledger/decisions.md) |
| Late signal is `late_trades_10m` from `trades_late`, not `numLateRecordsDropped` | PyFlink counts that metric only without a late side output, and this job has one | [D-008](ledger/decisions.md) |

Memory budget: steady state 5.95 GB; with Spark 8.95 GB; with the standby TaskManager 8.45 GB. Spark and the standby
never run together, so the worst case stays under about 11 GB free ([design.md](docs/design.md), section 9). The
TaskManager reserves 384 MiB task off-heap for PyFlink: with 0 it ran out of direct memory (reproduced); with 384 MiB it
survived 20 of 20 submissions and 26 failovers on a poison record ([M1.4 Neon review](ledger/reviews/M1.4-neon.md)).

## Operations

There is no scheduler. Ingest, serve and watch are long-running compose services; the Flink job is submitted once with
`make job`; Spark and dqkit run on demand. `watch` records alerts in `ops.alert`, logs them and, if `OBS_WEBHOOK_URL` is
set, makes at most one webhook attempt per alert transition. Spark writes its restatement and reconciliation alerts
directly into `ops.alert`, which stays the record ([design.md](docs/design.md), section 11).

### Exit codes

| Program | Code | Meaning and action |
|---|---|---|
| `streamagg-ingest` | 0, 1, 2 | A replay reached the end of its capture. Uncaught runtime error, for example a fill that stays short, a Kafka commit error, a closed websocket, a Coinbase `error` message: restart (compose does); start aborts the open transaction and rebuilds the tail. Bad arguments or an unknown product in `PRODUCTS` |
| `streamagg-serve` | 0 | `run` returned `drained`; only the test harness stops at the log end |
| | 65 | An undecodable `agg_1m` record; that batch writes nothing. Read the record at `ops.consumer_offset` before restarting |
| | 69 | Another serve holds the advisory lock; this one wrote nothing. Do not restart in a loop |
| | 75 | Fenced: the offset moved; rolled back. Restart; it seeks the offset stored in Postgres |
| `spark_oracle.py` | 0 | Dry run: no diffs. Apply: only correction kinds, applied (or already applied, same `run_id`) |
| | 1 | Dry run: a diff; rerun with `--apply`. Apply: a bug kind (`stream_ahead`, `value_mismatch`, `extra_in_stream`); a new run records a page-severity `ops.alert` row, an existing run ID none. Investigate `ops.recon_diff` |
| | 2 | Gate refused: watermark not past the cutoff, or serve not caught up. Retry once the watermark passes D+1 00:10 UTC and serve has caught up; `--cutoff` bypasses only the watermark gate |
| | 3 | Retention trimmed a `trades` partition past the day's start; the day can no longer be corrected from Kafka |
| | 4 | A duplicate `(product_id, trade_id)` or a rejected record; nothing written. Treat as an ingest bug |
| `dqkit run` | 0, 1, 2 | No rows; some check returned rows (read the samples); bad usage, empty checks folder or a check failed to run |
| `obskit watch` | 0, 2 | Stopped by SIGINT or SIGTERM; bad arguments. Any other exit is unhandled (Python's default 1) |

Sources: `main` in [ingest.py](src/streamagg/ingest.py) (`test_bad_replay_arguments_exit_2`,
`test_unknown_product_in_env_exits_2`; [M1.md](ledger/handoffs/M1.md)), [serve.py](src/streamagg/serve.py)
(`test_main_exit_codes`), [spark_oracle.py](src/streamagg/spark_oracle.py) (`GATE, RETENTION, REJECTED = 2, 3, 4`),
[dqkit](src/dqkit/__main__.py), [obskit](src/obskit/__main__.py). Exit 1 of ingest and obskit is read from code only.

### Runbook

Start, submit and stop are in [Run it](#run-it). SQL runs through
`docker compose exec -T postgres psql -U streamagg -d streamagg`; `psql` is not on the host ([L-004](ledger/lessons.md)).

| Task | Command |
|---|---|
| Resume after a cancel | `make job CHECKPOINT=<path to chk-N>`. Without it, `make job` refuses while a retained checkpoint exists; pass the latest retained checkpoint you want, so a resume never skips input or aborts a prepared transaction it could have committed |
| Run the dq checks | `DQ_CHECKS_DIR=dq/checks uv run python -m dqkit run`, with `.env` sourced |
| Check a day against batch | `docker compose --profile batch run --rm spark /opt/streamagg/src/streamagg/spark_oracle.py --day D` |
| Correct a day | The same with `--apply`; exit 2 means the gate is closed. With `--cutoff`, read the window watermark from Flink REST first and save it ([cutoff.txt](docs/evidence/M3.1/live/cutoff.txt)) |
| Check served rows against Coinbase | `uv run python scripts/rest_oracle.py --start <UTC> --end <UTC>`, with `end` at most the watermark minus 10 min |

After a long ingest outage, expect `late_trades_10m` to warn and served rows to be short: correct the day with Spark,
then rerun dq and the REST oracle ([Postmortem](#postmortem-a-two-hour-ingest-gap-became-63045-late-trades)). Count a
topic from offset 0 and filter by event time, never with `offsets_for_times`: event-time timestamps do not rise along
the log after a refill ([L-011](ledger/lessons.md)). Run one heavy job at a time: Spark and the standby TaskManager
never together. For drills and profile services, see the known issues in [Caveats](#caveats).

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
| `correction_lost` | A corrected window has no batch payload, is missing from `serve.agg_1m`, holds a lower count than the batch row, or has the same count with different values or ids |

### Alerts

From `RULES` in [alert.py](src/obskit/alert.py). An alert fires when the value is above the threshold (for the hold
time, where set) and resolves when it falls back.

- **Warn above:** `watermark_lag_s` 60, `late_trades_10m` 0, `freshness_s` 180, `restatement` 0 (written by Spark).
- **Page above:** `watermark_lag_s` 1,200, `checkpoint_duration_p99_ms` 15,000, `checkpoint_failures_5m` 0,
  `serve_lag_s` 120, `stuck_records` 0 for 90 s, `ingest_gap` 0 for 10 s, `ingest_heartbeat_age_s` 10,
  `serve_version_conflict` 0, `dq_violations` 0, `job_not_running` 0. `stuck_records` is the offset gap between the
  `agg_1m` uncommitted end and its last stable offset; a positive gap between checkpoints is normal.

On the live day ([live run](docs/evidence/M3.1/live/README.md), section 1) `serve_lag_s` paged once at stack start,
`freshness_s` warned 7 times, `late_trades_10m` and `restatement` warned once each (times in the Postmortem). No
`stuck_records`, `watermark_lag_s`, checkpoint, conflict or dq alert fired.

## Postmortem: a two-hour ingest gap became 63,045 late trades

Sources: [live run](docs/evidence/M3.1/live/README.md), [M3.2 report](docs/evidence/M3.2/report.md),
[STATE.md](ledger/STATE.md), [gate review](ledger/reviews/M3.1-gate.md). **What happened.** Not a crash. During the M1 build, ingest ran only as two smoke captures, started at 08:23:38 and
08:25:17 UTC (644 and 1,082 trades, [M1 handoff](ledger/handoffs/M1.md); first record in `trades` at 08:23:39). The live
services first started at 10:33. Ingest read its committed tail (the 08:26 trade ids) and filled the whole 2-hour gap
from REST: the largest late-data event in the saved experiments. The monitor was not running during the gap.

| Time (UTC) | Event |
|---|---|
| 08:26 | Last minute of the second smoke capture; the stream partly fired it for BTC, LTC, SOL and XRP |
| 10:27:08 | Flink job `9ed54f74` RUNNING, restored from savepoint 28 |
| 10:32:54 | `watch` starts: `serve_lag_s` pages at about 7,733.5 s and resolves 13 s later; 6 `freshness_s` warns |
| 10:33 | Ingest fills from REST, one product at a time: ETH at 10:33:05, XRP at 10:33:07 |
| 10:33:20 | `late_trades_10m` warns (3,720); resolves 10:39:16 |
| before 11:15 | M3.2 REST oracle, watermark 11:05:23 at its start: 10:34-10:55 matches; the 09:00-10:20 control exits 1 |
| 11:14:26 | Snapshot before any write: 63,045 records in `trades_late` |
| 11:15:35 | Watermark read 11:15:20.871; cutoff 11:05, scope ends 10:55 |
| after 11:15:35 | Spark dry run: 545 diffs. Apply: `run_id=2026-12-12-e5c992743342703f`, restatement alert at 11:17:48.882 ([snapshot-after.txt](docs/evidence/M3.1/live/snapshot-after.txt), line 42). Dry rerun: 0 diffs. Apply rerun: `applied=False` |
| 11:20:24 | SQL snapshot after; the REST oracle 08:24-11:05 and the control then match (not timed) |

**Why serve was short.** The fills ran one product at a time. Once the first products had filled, the window watermark
moved past 10:23, so most later fills arrived more than 10 minutes behind their windows and went to `trades_late`
(inferred from the fill log and per-product results). ETH filled first and was complete: 170 served rows, 0 diffs. XRP
matched 8 of 80 minutes in the control range. BTC, LTC, SOL and DOGE had no rows for most of 08:27 to 10:21.

**Impact.** 63,045 trades (BTC 50,001, DOGE 315, LTC 3,373, SOL 5,636, XRP 3,720), latest event 10:21:59.964480, were
missing from `serve.agg_1m` until the correction. `trades_late` ends at offset 63,048; the 3 extra offsets are
transaction markers. The correction restated 545 windows: 541 `missing_in_stream` and 4 `stream_behind` (the 08:26
windows of BTC, LTC, SOL and XRP). The largest hour, 09:00 BTC, went from 0 rows to 60, 30,229 trades. Within the
checked ranges, Kafka ids were contiguous and unique and the recompute and REST comparison matched the served rows.

**Root cause, and what it cost.** A designed limit, not a bug: allowed lateness is a configured 10 minutes and the
outage was about 2 hours, so the rest is the Spark correction's job. Served rows stayed short for about 45 minutes,
from 10:33 to the apply (inferred). The REST fill, the side output, `trade_id_gap` and the oracle's negative control
all worked. **Lesson:** a restart after a long stop is a late burst; expect `late_trades_10m` and correct the day.

**Also found: obskit read no watermark from the live job until `8d8f5f0`.** It looked up the window vertex by the uid
`win-agg-1m` and read `currentOutputWatermark`; the live vertex is `TumblingEventTimeWindows -> ...` and `/watermarks`
returns only `currentInputWatermark`, so `watermark_lag_s` was always `None`. Neon's M1.4 review found it
([M1.4-neon.md](ledger/reviews/M1.4-neon.md), finding 1); the unit test's fake vertex `win-agg-1m: Window` shared the
wrong assumption. Fixed at 10:38 (lag then 18.3 s); `watermark_lag_s` has 163 samples where other metrics have 193, 30
fewer, roughly five minutes at the nominal 10 s cadence (inferred). Lesson: read names from the live REST API first.

## Limits

The [Caveats](#caveats) apply too. Open findings from the [re-gate](ledger/reviews/M3.1-gate.md) and the final gate:

- **T2's epoch item read the wrong ids and has no control run (R4).** The harness reads the five highest-numbered agg
  sink ids ([drill.py](scripts/drill.py), `txn_epochs`). In the T3 runs the live producer was `streamagg-agg1m-0-4`
  while the highest id was `-0-240` ([t3-open-900000-verdict.txt](docs/evidence/M3.1/drills/t3-open-900000-verdict.txt)),
  so the ids T2 checked were most likely not the paused TaskManager's producers. T2 still passes D-010 on self-cancel.
- **The T2 harness's `replay.wait()` is not asserted by a test (R7).** The branch did not fire in the runs.
- **"Equal count means the same set" holds within one restored state lineage (R8).** A restore that drops window state
  restarts a window at count 1 over a different set; an equal count with other values is then rejected as
  `serve_version_conflict` ([design.md](docs/design.md), section 6). The T5 drill had 0 re-fires ([t5-drill-verdict.txt](docs/evidence/M3.1/drills/t5-drill-verdict.txt)) and the final
  variants verdict reports no re-fire count, so `count_drops` was never seen failing; "no window restarts at count 1" rests on the oracle's 0 short and 0 mismatched.
- **T4 is untested across a day boundary (R9).** Captures start 2026-12-12 08:23 UTC and none spans 00:00 UTC.
- **An expired pre-committed transaction can lose output until the Spark correction** ([design.md](docs/design.md),
  crash table). No drill holds a pre-committed transaction past its timeout; the broker's abort is shown only by
  `test_the_broker_aborts_a_transaction_left_open_past_its_timeout`.
- **No JobManager high availability.** Restore by hand with `make job CHECKPOINT=<latest chk>`; never exercised.
- **The correction is manual.** The operator picks the day; nothing reads `trades_late` to choose it.
- **Webhook alerts get at most one attempt per alert transition.**
- **Coinbase can drop websocket messages.** Ingest depends on REST returning every id; a fill that stays short stops it.

### Not built

| Item | Status |
|---|---|
| Avro and a schema registry | JSON with a versioned contract test ([design.md](docs/design.md), section 12) |
| Prometheus, Grafana | obskit polls Flink REST into `ops.metric` |
| S3 or MinIO for checkpoints | A local volume |
| Rescale from 8 to 16, hot keys, unaligned checkpoints | One TaskManager; max parallelism fixed at 128 keeps a rescale possible |
| "Checkpoint under 10 s at 200 GB" | State is about 13 KB (inferred) |
| Session windows, 48 partitions, Testcontainers, 7 synthetic days | 6 products, compose services in CI, live data and captured replays |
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
`.env`). The Coinbase endpoints need no key. Captures under `data/`, logs under `logs/`, screenshots under
`results/screens/` and the Docker volumes are not in git.

## Tests and checks

| Command | Runs | Result |
|---|---|---|
| `uv run pytest tests/unit -q` | Trade contract, ingest, serve, obskit, dqkit, REST oracle, chaos and drill harness | Lead reports 180 passed at `41d7f8d`, no output saved. Fact-check: 168 passed in 1.24 s in the CI log at `6cc05eb` |
| `uv run ruff check .` | Lint, whole repository | No local output saved. Fact-check: lint green in the CI log at `6cc05eb` |
| `uv run pytest tests/integration -q` | Real Postgres and Kafka: schema, serve, ingest, dq, obskit, chaos SQL, Kafka fencing and timeout | Lead reports 64 passed at `41d7f8d` on the local stack, no output saved. Fact-check: 64 passed in 75.30 s in the CI log at `6cc05eb` |
| `uv run pytest tests/flink` | Flink job on the compose stack: read_committed gate, restore, lateness, 25 failovers | 4 passed in 327.47 s ([green-fix-round.txt](docs/evidence/M1.4/green-fix-round.txt)) |
| `uv run pytest tests/spark -q` | Spark oracle in its container: recompute, gate, retention, duplicates, apply once | 20 passed in 307 s at `f6d2775` ([M1.8-fix-review.md](ledger/reviews/M1.8-fix-review.md)) |

CI ([ci.yml](.github/workflows/ci.yml)) runs `uv sync --locked`, `ruff check`, `ruff format --check` (added in
`22d63d8`), the unit tests and the integration tests against `postgres:17.12` and `apache/kafka:4.4.0` services, with
actions pinned to commit SHAs. CI run [49036542938](https://github.com/DhanushAnegondi/exactly-once-aggregations/actions/runs/49036542938) on `1652f7c` is green and covers every code commit, including the
format step. The fact-check reports that the earlier run
[49019072452](https://github.com/DhanushAnegondi/exactly-once-aggregations/actions/runs/49019072452/job/150776086701) on `6cc05eb` ran 168 unit and 64 integration tests. The gate was seen failing for real: run 48956095339 on an unquoted int64 in the workflow
YAML ([L-006](ledger/lessons.md)) and run 48956171761 on an integration failure ([M2.2 review](ledger/reviews/M2.2-review.md)).

## How it was built

Claude Code agents built it on 2026-12-12, one milestone at a time. Each [PLAN.md](PLAN.md) row names an owner agent,
its skills, a model and a reviewer. A governor agent (Fable) audits each handoff against that table using the tool-call
trace, which a hook (`.claude/hooks/trace.py`) writes to the git-ignored `ledger/trace.jsonl`; an `ok: true` row only
means the tool returned (I-003), and Neon and Sol, run outside Claude Code, left no rows (I-008). A tracer agent (Haiku)
keeps the [run table](ledger/agent-runs.md) and the [lessons](ledger/lessons.md). Project memory: [STATE](ledger/STATE.md),
[decisions](ledger/decisions.md), [governance](ledger/governance.md), [handoffs](ledger/handoffs/).

Every review is filed verbatim in [ledger/reviews/](ledger/reviews/). M0.3 design: BLOCK from Neon and Opus, then SHIP
WITH FIXES on the Neon re-gate. M1.4: BLOCK, then SHIP from Neon after a fix round. M1.8: BLOCK, then SHIP WITH FIXES.
M1.3, M1.5, M1.6, M1.7, M2.1, M2.2 and M4.1: SHIP WITH FIXES. M1.2 (the DDL): PASS WITH NOTES from a Sonnet
data-reviewer standing in for Neon, filed at the final gate. M3.2: the fact-check failed the deliverable as incomplete
while passing the oracle logic; the refute review ruled HOLDS WITH FIXES. The M3.1 gate (Fable) was BLOCK on the drills
and the T10 exit code, and its re-gate stayed BLOCK on T2 and T3; the final T2, T3 and T5 variants runs came after it,
under the lead's rulings D-010 and D-011. The final governor gate read those runs, confirmed each PASS, sent back three
record gaps and the T2 epoch wording, returned SEND-BACK (narrow); after those fixes, all applied, the verdict is **ACCEPT-WITH-LIMITS**, not rerun ([governance.md](ledger/governance.md),
Final gate). The M4.2 README fact-check (Sol) returned FAIL with 11 findings, all applied
([M4.2-factcheck-sol.md](ledger/reviews/M4.2-factcheck-sol.md)). The length rewrite was re-checked against the
evidence (Sonnet fact-checker, FAIL on 4 lost qualifiers, all fixed) ([M4.3-readme-recheck.md](ledger/reviews/M4.3-readme-recheck.md)).

Model fallbacks and deviations ([STATE.md](ledger/STATE.md), [governance.md](ledger/governance.md)): Sol hit its usage
limit at M0.3, so that review ran as data-reviewer on Opus beside Neon. Neon ran out of quota at about 10:50 UTC; the
M4.1 design review moved to Sonnet, and the M3.2 oracle Neon wrote was fact-checked and refuted on Opus, after which the
lead fixed 4 oracle defects test-first. The lead fixed the serve T10 exit code and the design's `--cutoff` wording
itself, not the M1 owner. Both parts of this README ran on Opus, not Sonnet, because the previous project's README was criticised. The
cicd-engineer (M2.2) skipped `ponytail-review` and `poteto-mode`; not sent back, because the code review and four green
CI runs covered it. Two other skill-skip flags were false positives ([L-012](ledger/lessons.md)).

| Milestone | Commits | What landed |
|---|---|---|
| M0 design and runtime | `9ec0f92`, `97a1d38`, `ac0a4c5`, `ae68d0f`, `e45783b`, `c67b3ce` | Harness, design and interfaces, revision 1 after two BLOCK reviews, compose stack |
| M1 build | `8421d9e`, `ef6834f`, `118e650`, `7b81e42`, `7cad26c`, `e884cdc`, `003b891`, `ee4d9c3`, `420a190` | DDL, trade contract, dqkit, obskit, serve, ingest, Flink job, Spark oracle, lead merge fixes |
| M1 fix round | `c31ee80`, `65ff635`, `1454869`, `7ecfba0`, `8d8f5f0` | Oracle gate, TaskManager off-heap, Flink gates, ingest reporter, obskit watermark |
| M2.1 harness, M2.2 CI | `c723625`, `fcf1cb2`, `3566b96`; `cbfa563`, `28f5627`, `b457dc5`, `9cd8ea1` | Chaos and drill harness, standby TaskManager; CI workflow, YAML float fix, stuck-records race fix |
| M3.2 oracle, M4.1 figures | `b49cc15`; `e9c299a`, `720c27f`, `e3bca50`, `7932f7f` | Independent Coinbase REST oracle; stack diagram and five figures, review fixes |
| M3.1 proof | `fc44f81`, `21474c0`, `67251c6`, `caa5475`, `ce78e2f`, `b869193` | Live run and correction, chaos x20 and T6-T10, drills, latency curve, T10 fix and rerun |
| M3.1 drills and fixes | `735dd8b`, `b717f82`, `20dd468`, `ad89f1d`, `42cb38c`, `0140493`, `b4650c8`, `205634d`, `f3ce47a`, `d730d50`, `41d7f8d` | T2 on the fixed harness, T3 void twice, T4, T5 drill and variants; real-broker tests (D-010, D-011); T3 open-transaction trigger; R3, R5, R6 harness fixes; chaos reset with `--no-deps` |

## Credits

- Market data: Coinbase Exchange public market data, websocket feed and REST API, described in the Coinbase docs as "our
  traditional feed which is available without authentication" ([C1](docs/sources/coinbase.md)). Bulk captures stay in
  the git-ignored `data/`, but this repository does track market data and derived works: real trade records
  ([interfaces.md](docs/interfaces.md), [trades-first-record.txt](docs/evidence/M3.1/live/trades-first-record.txt),
  [test_trade.py](tests/unit/test_trade.py)), per-minute aggregates in the evidence CSVs, the figures and the demo
  whiteboard. The fact-check reports that Coinbase's Market Data Terms of Use limit use to personal or research purposes
  and require prior written consent to redistribute market data or derived works; this project could not fetch the
  terms (HTTP 403), so that is unverified. Whether Coinbase has consented to any of this material is also unverified.
- Logos in the figures: fetched by the `stack-diagram` skill from svgl and the gilbarbara logos collection; source URL
  per icon in [manifest.json](docs/figures/src/icons/manifest.json).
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
| `docs/design.md`, `docs/interfaces.md`, `docs/sources/` | Design, the contract, source cards (Coinbase, Flink, Kafka, Python clients, Spark) |
| `docs/evidence/` | M1.4 Flink gates, M2.1 harness, M3.1 live run, chaos, drills and latency, M3.2 oracle |
| `docs/demo/`, `docs/figures/` | Demo transcript and whiteboard; the stack diagram and five figures with HTML sources and generators |
| `docs/style/`, `docs/spec/` | Figure style and the Inter font; the two reference READMEs this one follows |
| `ledger/` | State, decisions, governance, lessons, agent runs, handoffs, reviews (`ledger/trace.jsonl` is git-ignored) |
| `.github/workflows/` | CI |
