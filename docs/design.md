# DE-05 design: exactly-once 1-minute trade aggregates

Status: proposed, revision 1 (M0.3, 2026-12-12; rulings `ledger/reviews/M0.3-rulings.md`). Owner: data-architect. Reviewers: data-reviewer (Neon), Sol.
Tool facts cite `docs/sources/` cards (F, K, C, S, P ids); anything else is marked unverified.
Builders code against `docs/interfaces.md`.

## 1. Objective

Every Coinbase Exchange trade for 6 USD products lands in exactly one per-product 1-minute aggregate in Postgres,
across crashes of ingest, broker, TaskManager, serve and Postgres. After the Spark correction, the stream equals a
batch recompute of the archived `trades` topic (count, volume, notional, open, high, low, close). Hourly and daily
figures are views over the 1-minute table, so they cannot drift from it.
Why stream: the refuse-first rule would make a 1-minute bar read by a person a batch job. No consumer acts inside a
minute here. Streaming is lifted because the spec's subject is barriers, 2PC and watermarks, not a latency need.

## 2. Requirements and sizing

| Dimension | Value | Evidence |
|---|---|---|
| Freshness, window end to row in `serve.agg_1m` | p99 < 45 s | cited, spec slo |
| Recovery after TaskManager loss | < 2 min | cited, spec slo |
| Correctness | 0 dup, 0 missing after 20 kills; stream = batch after correction, < 0.1% daily diff before | cited, spec + PLAN DoD 3-4 |
| Volume now | 12.8 trades/s, all 6 products (1,154 matches in 90 s, websocket, 2026-12-12 ~07:35 UTC) | measured |
| Skew, trades/min (last 1000 REST trades each) | BTC 1,291, ETH 94, SOL 54, LTC 53, XRP 33, DOGE 3.7 | measured |
| Peak for design | 10x = 130 trades/s | inferred (no peak measured) |
| Arrival lag `received_at - time` | p50 0.051 s, p99 0.096 s, max 0.190 s (includes clock skew) | measured |
| Disorder | 0 of 1,154 trades back in time within a product; cross-product max 0.001 s; 0 id gaps | measured |
| Retention | topics unlimited (`retention.ms=-1`: records carry event-time timestamps, so a replayed capture must not expire on landing); `serve.agg_1m` kept; `ops.metric` 14 d | decided (M1.4) |
| PII | none: public market data; order ids and side dropped at ingest | inferred |
| Cost ceiling | $0, one laptop (8 CPU, 15 GB, ~11 GB free RAM, 95 GB free disk); REST <= 8 req/s of 10 (C5) | measured + cited |

Arithmetic (inferred): 12.8/s x 86,400 = 1.1 M trades/day x ~200 B (REST body 125-129 B measured + key + 2 fields)
= 0.22 GB/day, 1.6 GB per 7-day retention, 16 GB at 10x. `serve.agg_1m` <= 6 x 1,440 = 8,640 rows/day, under
9.5 M rows (~2 GB with index) in 3 years. `agg_1m` carries ~8,640 records/day and does not grow with trade volume.

## 3. Data flow, grain and keys

Coinbase ws (`matches`, `heartbeat`) -> `ingest` -> Kafka `trades` -> PyFlink -> Kafka `agg_1m` and `trades_late`
(both 2PC) -> `serve` -> `serve.agg_1m` -> views `serve.agg_1h`, `serve.agg_1d`. Spark reads `trades`, diffs with
`serve.agg_1m` and writes corrections. `watch` (obskit) reads Flink REST, Kafka and Postgres into `ops.*`.

| Dataset | Grain, key | Version | Writer | Reader |
|---|---|---|---|---|
| `trades` (6 partitions, one per product by the frozen table in `interfaces.md`, retention -1) | one record per (product_id, trade_id), per product ids rise by exactly 1 | trade_id (Coinbase) | ingest | Flink, Spark, obskit (lateness) |
| `trades_late` (1 partition, no key, retention -1) | one record per trade later than window end + 10 min | - | Flink | obskit (late rate), correction (dirty days) |
| `agg_1m` (1 partition, no key, retention -1) | one record per fire of (product_id, window_start) | `trade_count` | Flink | serve |
| `serve.agg_1m` | one row per (product_id, window_start) minute with >= 1 trade; empty minutes have no row | `trade_count` | serve, Spark | views, dqkit, oracle |
| `serve.agg_1h`, `serve.agg_1d` | views, one row per (product_id, UTC hour) and (product_id, UTC `date`) | - | - | consumers |
| `ops.consumer_offset` | one row per (topic, partition) | `next_offset` | serve | serve on start |
| `ops.recon_run`, `ops.recon_diff` | one per (day, recomputed rows); one per (run, product, window) | - | Spark | contract queries, README |
| `ops.metric`, `ops.alert` | sample per (name, labels, observed_at); row per alert state change | - | obskit | drills, gate, README |

Deletes: Coinbase never deletes or edits a trade; the contract says the source has no delete path. Event id is
`(product_id, trade_id)`, minted by Coinbase before any send (streaming rule 1). Instants and business day are UTC.

## 4. Exactly-once, hop by hop

**Hop 1, Coinbase -> `trades`.** Invariant: per product, committed ids in `trades` are `m, m+1, m+2, ...`, no gap,
no repeat. Each product has its own partition (frozen table in `interfaces.md`). Ingest skips `trade_id <= max_id`.
A match or heartbeat with `trade_id > max_id + 1` triggers a REST fill of `(max_id, trade_id)` before the next live
trade. REST pages come newest first (measured: `after=863066511` returned 863066510..863066506), so ingest sorts
each fill ascending; a fill must return exactly `trade_id - max_id - 1` ids, else it retries. The producer is
transactional (`transactional.id=streamagg-ingest`, commit every 250 ms). `max_id` advances only after
`commit_transaction()` returns. Inside a batch, skips and gap checks use `pending_max_id` (committed `max_id`, then
each id buffered in the open transaction), so trade #2 of a batch is neither refetched nor duplicated (M0.3 re-gate). Any abort or commit error exits the
process; start is the only recovery: `init_transactions()` aborts the dead instance's open transaction (K7, P6),
then ingest scans each partition back from its `read_committed` end, past commit markers, to the last data record:
its `trade_id` is `max_id`. An empty partition seeds `max_id` from the websocket `last_match`, never produced.
Commit and retry unit: one 250 ms transaction.
Challenge to the lead's "idempotent producer": idempotence holds within one producer session only (K6). A batch in
flight at a crash can land after the restarted ingest read the tail, and the REST fill writes those ids a second
time. The cost of closing that gap: 4 commits/s, and the Flink source and Spark read `read_committed`.

**Hop 2, `trades` -> Flink -> `agg_1m`, `trades_late`.** Invariant: a sink record becomes visible exactly when the
checkpoint covering its inputs completes. After a restore, window state reflects exactly the trades before that
barrier. Source offsets, RocksDB window state and the sink pre-commit form one checkpoint: 30 s, incremental,
`execution.checkpointing.*` keys (F18). Both sinks are `KafkaSink` EXACTLY_ONCE, prefixes `streamagg-agg1m` and
`streamagg-late` (F15, F16). The producer's `transaction.timeout.ms=900000` equals the broker cap (K4). That is
3.75x the bound F16 asks for: checkpoint timeout 2 min + max restart 2 min. Commit unit: one checkpoint; retry:
restore from the last completed one. A fresh submit starts the source at `KafkaOffsetsInitializer.earliest()`;
`make job` refuses without `CHECKPOINT=` (`flink run -s`) while a retained checkpoint exists, so a resume never
skips input or aborts a prepared transaction it could have committed. Kafka 4.4 runs transaction version 2 (Opus probe): the M1.4
spike checks a restored job commits a prepared transaction under it, else pins `transaction.version=1` (recorded).

**Hop 3, `agg_1m` -> `serve.agg_1m`.** Invariant: `serve.agg_1m` equals the fold of committed `agg_1m` records
`[0, next_offset)` under "highest `trade_count` wins", and `ops.consumer_offset` holds that `next_offset`. Serve
sets `isolation.level=read_committed` explicitly (the librdkafka default differs from Java, P5) and
`enable.auto.commit=false`, `auto.offset.reset=error`. At start it takes `pg_try_advisory_lock` and exits if
another serve holds it. It manually assigns partition 0 at the stored offset (P2). Each poll batch is one Postgres
transaction: collapse the batch to the highest `trade_count` per (product_id, window_start) (a replay can carry two
fires of one window, and a multi-row upsert touching a row twice fails), upsert in key order
`... where excluded.trade_count > serve.agg_1m.trade_count`, then
`update ops.consumer_offset set next_offset = :n where topic = :t and partition = :p and next_offset = :expected`.
Zero rows updated means a zombie moved it: roll back and exit (streaming rule 3).

**Hop 4, Spark -> `serve.agg_1m`.** Invariant: after an apply run for day D, every window of D whose diff is a
correction kind (`missing_in_stream`, `stream_behind`) equals the recompute of `trades` up to the recorded end
offsets; bug kinds are recorded in `ops.recon_diff` and paged, never applied. One Postgres transaction writes `ops.recon_run` (`run_id` = day + sha256
of the recomputed rows, insert-or-nothing), the diff rows and the guarded upserts. A rerun over the same trades is a
no-op; a crash leaves nothing.

| Crash point | What survives | Why no loss or double count |
|---|---|---|
| ingest mid-transaction | open txn, aborted by the next `init_transactions` or its 60 s timeout | tail re-read `read_committed`, REST fills the rest |
| ingest after a commit | committed batch | the tail read includes it; the skip rule drops websocket repeats |
| ingest abort or commit error | committed batches only; `max_id` was not advanced | process exits; restart runs `init_transactions` and the tail rebuild, the gap refills from REST |
| Flink between checkpoints | last checkpoint, prepared txn | offsets rewind; the pending txn is committed or aborted with its checkpoint (F16) |
| Flink after checkpoint, before commit | prepared txn (< 15 min) | recovery commits it; past 15 min the broker aborts it and output is lost (T3); meanwhile it holds the `agg_1m` LSO, so serve stalls |
| Flink job cancelled, then resumed | retained checkpoint | `make job` requires `CHECKPOINT=`; restore commits or aborts the pending txn as above |
| JobManager killed | retained checkpoints on `flink-state` | no HA: the job is gone (unverified for a 2.3 session cluster); `make job CHECKPOINT=<latest chk>` resumes it |
| serve between upsert and offset | nothing (same txn) | rollback; restart seeks the old offset |
| Postgres, anywhere | committed txns (fsync on) | serve exits, restarts, seeks the DB offset |
| Spark mid-write | nothing (one txn) | rerun the day |

No checkpoint ahead of data: each progress marker commits in the same unit as the data it covers.

## 5. Event time, watermarks, lateness

- Event time is the trade `time`. Ingest sets the Kafka record timestamp to `time` floored to ms, never wall clock;
  flooring microseconds keeps every trade in its minute. The `WatermarkStrategy` has no Python timestamp
  assigner, so the KafkaSource takes the record timestamp and emits a watermark per split (partition) before the
  operators merge them (F5, F7). `parse-trade` asserts record timestamp = floored `time` and fails the job on a miss.
- `for_bounded_out_of_orderness(2 s).with_idleness(10 s)`, merged by min. The bound is 10x the measured max arrival
  lag. DOGE trades about every 16 s, so its partition idles after 10 s, holding the merged watermark back up to
  10 s first; a woken trade is near now, ahead of the watermark.
- Windows: 1-minute tumbling by event time, keyed by `product_id`, `allowed_lateness(600000)` (F9), and
  `side_output_late_data` to `trades_late` (F10). Max parallelism 128, parallelism 1, `uid` on every operator
  (F13, F14).
- What 10 min means here: an ingest outage of T is filled after restart, so those trades arrive T late. Under
  10 min they re-fire windows; past it they go to `trades_late` and the correction. The measured feed lateness is
  under 0.2 s, so 10 min is an outage budget, not a percentile. The spec's 99.9% figure came from a synthetic model.
- State: 6 keys x 11 open windows ((1 + 10) / 1) x ~200 B = ~13 KB (inferred); checkpoint size is measured.
- Latency (inferred; measured at M3.1): window end + 2 s bound + up to 10 s idleness + wait for checkpoint (0 to
  interval) + checkpoint and poll ~2 s gives p99 ~ 14 + 0.99 x interval: 44 s at 30 s (1 s inside the slo), 73 s at
  60 s. If M3.1 measures p99 > 45 s at 30 s, the interval drops to 20 s (~34 s). It is measured as
  `first_seen_at - window end`. An event's wait inside its minute (up to 60 s) is excluded by construction.

## 6. Revision semantics and money

The revision of a window is its `trade_count`. Each fire emits the full aggregate of the trades the window holds.
The trade set only grows, since trades are never deleted and each late fire is triggered by one added trade, so
`trade_count` rises strictly per fire. Equal counts mean the same set (ids are unique), so equal values. The rule
also orders stream against batch, because the batch set is a superset. Replays after a restore emit the same
counts, and the `>` guard drops them.
Limit: "equal count = same set" holds only within one restored state lineage. A restore that drops window state
(`--allowNonRestoredState` without `win-agg-1m`) restarts a window at count 1 over a different set, and an equal
count with other values is then silently rejected. Serve counts those rejects (equal `trade_count`, any value
column different) as `serve_version_conflict`, page on > 0; T5 asserts 0.
Challenge to the lead's "revision per window fire": a fire counter needs `window_state()` on the `aggregate(...)`
path, which is unverified (F12), and it cannot order a Spark correction against a stream fire. Event time and
offset are rejected as versions: event times tie, and offsets are not comparable across writers (streaming rule 2).

Money is exact end to end: decimal strings in JSON, Python `Decimal` (precision 38) in Flink, `numeric` in Postgres,
Spark casts price and size to `DecimalType(18,8)` so `price * size` is `(37,16)` with no rounding (Spark decimal
precision rules: unverified, no card; the M1.8 test pins one hand-computed minute). Price and size carry 8 decimals
(measured); `scale_overflow` fails on `volume` scale > 8 or `notional` scale > 16. Open and close are the prices of
the lowest and highest trade_id, in a window and in the rollups; high and low are max and min. There are no ties.

## 7. Late path and Spark correction

1. Ready: the cutoff is D+1 00:10 UTC, or `--cutoff` for a drill on a same-day capture; scope is the windows of D
   ending by cutoff - 10 min. Without `--cutoff`, run only when the Flink watermark (REST, F19) is past the cutoff, so no stream fire
   touches the scope again, and serve has caught up: the section 11 lag probe finds no data record at or after
   `next_offset`. `--cutoff` is an operator override: the oracle skips its watermark check and the caller states the
   watermark it read (the chaos harness derives the cutoff from the same 2 s bound; M3.1 live apply recorded 11:15:20 for
   cutoff 11:05). Serve-caught-up and retention are always checked. Refuse the day when retention has trimmed a `trades` partition (log start offset > 0) and its
   earliest record is after D 00:00: the batch would miss trades the stream counted.
2. Read `trades` earliest to the end offsets captured at start (S2), `kafka.isolation.level=read_committed` (S4,
   unverified: M1.8 spike gate; the run asserts 0 duplicate `(product_id, trade_id)`), filter `time` to the scope.
   Reverse trigger: a scan over 5 min starts from `startingTimestamp` (S3). Recompute per section 6.
3. Diff: full outer join with `serve.agg_1m` restricted to the same scope as step 2 (<= 8,640 rows, in the driver). `missing_in_stream` and
   `stream_behind` are corrected; `stream_ahead`, `value_mismatch` (equal count) and `extra_in_stream` are bugs:
   never written, page alert.
4. `--apply`: one Postgres txn with the `recon_run` row, `recon_diff` rows (both rows as jsonb) and guarded upserts,
   `source='batch'`. Without `--apply` it prints the diff and exits 1 on any row: the "stream equals batch" check.
5. Same day and same recomputed rows give the same `run_id`: insert does nothing, exit 0. New late trades give a
   new run touching only changed windows. `trades_late` is not read for values; `trades` holds every trade.

## 8. Alternatives: engine and sink, at 1x and 10x

All figures are inferred estimates, except the measured input rate. There is no fork record yet: the arms run at
M1.4.

| Metric | A: PyFlink 2PC + serve (pick) | B: Spark Structured Streaming, foreachBatch upsert | C: plain Python consumer, offsets in the Postgres txn |
|---|---|---|---|
| RAM steady | JM 1.0 + TM 2.0 + serve 0.1 = 3.1 GB, same at 10x | driver 2-3 GB | 0.15 GB (0.2 GB at 10x) |
| Kafka txn commits | 2 per 30 s, same at 10x | 0 | 0 |
| Postgres txns | <= 1/s when `agg_1m` has records (~0.1/s) | 1 per trigger | ~1/s, one per poll |
| Postgres row writes/day | ~8,640 + re-fires, same at 10x | ~8,640 x fires per trigger | ~520 k row updates (<= 6 per poll), same at 10x |
| `trades` bytes read/day | 0.22 GB (2.2 GB) | 0.22 GB (2.2 GB) | 0.22 GB (2.2 GB) |
| Shuffles | 1 keyBy | 1 per micro-batch | 0 |
| p99 window end -> visible | ~44 s | ~40 s at a 30 s trigger | ~1 s running value; no point marks a window final |
| Rows past the bound | side output, counted | dropped by watermark (no side output; unverified, no card) | none, every trade is added |
| Spec mechanics shown | barriers, RocksDB, 2PC, fencing, watermarks | watermark, idempotent sink | none |
| Unverified risk | Python EXACTLY_ONCE example (F15), Decimal accumulator type | late handling | low |

Pick A, because the spec's engine and sink decisions are the subject of the project. C is cheaper on every cost
line and is also exactly-once (streaming rules 1 and 3); it loses only on what the project must show. B is
dominated: A's cost, silent late drops, no 2PC.
Reverse trigger to C, any one: (1) the M1.4 spike cannot show within one working day an `agg_1m` record invisible
to `read_committed` until its checkpoint completes; (2) JM + TM RSS > 4 GB at 1x; (3) the goal becomes serving
numbers rather than showing Flink.

## 9. Memory budget

| Container | Image | Limit | Setting |
|---|---|---|---|
| kafka | `apache/kafka:4.4.0` (K1) | 1.0 GB | `KAFKA_HEAP_OPTS=-Xmx512m -Xms512m` |
| jobmanager | `streamagg/flink:2.3.1` from `flink:2.3.1-scala_2.12-java17` (F23) | 1.2 GB | `jobmanager.memory.process.size: 1024m` |
| taskmanager | same | 2.5 GB | `taskmanager.memory.process.size: 2048m`, 2 slots, Python workers inside |
| postgres | `postgres:17.12` (local image; DDL validated on it) | 0.5 GB | `shared_buffers=128MB` |
| ingest, serve, watch | `streamagg/app` (Python 3.12) | 0.25 GB each | - |
| spark (on demand) | `spark:4.0.5-scala2.13-java17-python3-ubuntu` (S5) | 3.0 GB | `--driver-memory 2g`, `local[4]` |
| taskmanager-standby (drill profile) | `streamagg/flink:2.3.1` | 2.5 GB | zombie drill only |

Steady state is 5.95 GB; with Spark 8.95 GB; with the standby 8.45 GB. Spark and the standby never run together
(uni-de: one heavy job at a time), so the worst case stays under ~11 GB free.

## 10. Failure table

Chaos runs and drills start on an empty stack (`make down -v`): `make replay` refuses unless live ingest is stopped
and `trades` is empty, since replay reuses the live transactional id and the skip rule.

| # | Failure | Injection | Expected observable result |
|---|---|---|---|
| T1 | Idle partition (spec) | run ingest without 2 products (so 2 partitions) for 3 min, then with all | active products keep firing; watermark lag < 60 s; the returning fills re-fire windows (`trade_count` rises) |
| T2 | Zombie TaskManager (spec) | `docker pause taskmanager` past the JM heartbeat timeout (key and default unverified), start the standby, unpause | job runs on the standby; the agg sink producer epochs bump (`kafka-transactions.sh describe`); the zombie writes nothing after unpause: it either cancels its tasks on its own JM heartbeat timeout (TM log) or is fenced with `ProducerFencedException` (K7, F17; broker fencing proven in `tests/integration/test_kafka_semantics.py`, D-010); oracle 0 dup, 0 missing |
| T3 | Transaction timeout (spec) | sink `transaction.timeout.ms=60000`; `docker pause taskmanager` while `agg_1m` holds an open transaction with data (log end > LSO), 3 min; repeat at 900000. The loss case (checkpoint N complete, commit not yet sent) lasts milliseconds and cannot be hit from outside; the broker expiry it depends on is proven in `tests/integration/test_kafka_semantics.py` (D-011) | 60 s: windows missing vs the oracle only for the recorded pending txns; 900 s: 0 missing. No pending txn caught: the run is void and repeats. The report states what was observed |
| T4 | Late burst (spec) | `ingest replay --hold DOGE-USD=1200` on a capture spanning 00:00 UTC, then `=300` | 20 min: held trades in `trades_late`, correction, then `--check` exits 0; 5 min: re-fires only |
| T5 | Redeploy breaks state (spec) | stop with savepoint (F22), redeploy a reordered variant; then one with an operator removed | read from `agg_1m`: uids restore state (no window restarts at count 1); removing `sink-trades-late` fails restore until `--allowNonRestoredState`; `serve_version_conflict` = 0 |
| T6 | ingest crash | `docker kill -s KILL ingest` x5 | contiguity checks pass; `src='rest'` > 0; no id twice |
| T7 | Broker crash | `docker kill kafka`, start after 60 s | Flink restores, ingest restarts and fills; oracle 0 dup, 0 missing |
| T8 | TaskManager crash | `docker kill taskmanager` x20 in a replay | restart < 2 min (Flink REST job timeline); oracle 0 dup, 0 missing |
| T9 | serve crash | `docker kill serve` x20, plus a test hook killing between upsert and offset update | `serve.agg_1m` equals the fold of `agg_1m`; offsets match |
| T10 | Second serve | start another serve on the same DB | `pg_try_advisory_lock` fails, it exits non-zero; the offset CAS still fences a zombie (unit test) |
| T11 | Postgres crash | `docker kill postgres` | serve restarts; lag alert fires then clears; 0 dup, 0 missing |
| T12 | Websocket drops a match (C2) | unit test, fake feed skipping ids | heartbeat `last_trade_id` triggers a REST fill; output contiguous |
| T13 | Spark crash mid-write | kill the driver after the diff | no `recon_run` row; rerun applies once |

## 11. Observability (obskit -> `ops.metric`; alerts -> `ops.alert`, log, webhook)

| Metric | Source | Alert |
|---|---|---|
| watermark lag: now - min `currentInputWatermark` over subtasks of the vertex named `TumblingEventTimeWindows...` | Flink REST `/vertices/:id/watermarks` (F19; ids read from the live job 2026-12-12) | warn > 60 s; page > 20 min (spec: 2 x lateness) |
| checkpoint duration p99, size, failures | `/jobs/:id/checkpoints` (F19) | page p99 > 15 s (half the interval) or any failure in 5 min |
| late rate | `trades_late` per 10 min (`numLateRecordsDropped` is not used: PyFlink counts it only without a late side output, and this job has one) | warn on > 0 late |
| serve lag in time | `read_committed` probe from `next_offset` (short timeout): now - timestamp of the first data record, 0 when none arrives before the end (commit markers hold offsets) | page > 120 s |
| stuck transaction | `agg_1m` log end - LSO (K5) | page when > 0 for 90 s (3 x interval) |
| ingest gap | heartbeat `last_trade_id` - produced `max_id`; heartbeat age | page on gap > 0 for 10 s or age > 10 s |
| freshness (live only) | per product: now - max window end in `serve.agg_1m`; a product with no row counts as stale | warn > 3 min |
| version conflict | `serve_version_conflict` count written by serve (section 6) | page > 0 |
| dq | `dqkit run` over `dq/checks/*.sql`: replay-safe checks only, no wall clock | page on any row |

Webhook delivery is at most once: a crash between the `ops.alert` insert and the webhook call loses that page; `ops.alert` stays the record (M1.6 ruling).

## 12. Cut from the spec

| Cut | Why |
|---|---|
| Avro, Schema Registry | one writer and one reader per topic, deployed together; `interfaces.md` schemas + a contract test on the examples |
| Prometheus, Grafana | obskit polls Flink REST into `ops.metric`; no dashboard reader |
| S3, MinIO | checkpoints and savepoints on a local volume (`file:///flink/...`), one TaskManager |
| Rescale 8 -> 16, hot keys, unaligned checkpoints under throttling | one TaskManager on a laptop; max parallelism fixed at 128 keeps a rescale possible |
| "Checkpoint < 10 s at 200 GB" | state is ~13 KB; the measured duration is reported |
| Session windows, 48 partitions, Testcontainers, 7 synthetic days | no reader; 6 products; compose services in CI; live days plus captured replays |

## 13. Consumer contract (`serve.agg_1m` and rollups)

Grain: one row per (product_id, window_start) with >= 1 trade. A correction restates the row in place, and the old
values stay in `ops.recon_diff.stream_row`. Source grain is (product_id, trade_id) unique and contiguous: 0 gaps and
0 repeats in 1,154 websocket and 6,000 REST trades (measured). `source_grain` on the capture is due at M1.3. Zone:
UTC.

| Measure | Type | Currency | Additivity |
|---|---|---|---|
| trade_count | integer | - | additive |
| volume | numeric, exact | base asset of `product_id` | additive within a product |
| notional | numeric, exact | quote (USD for all 6) | additive within one quote currency |
| open_price, close_price | numeric | USD | non-additive: first, last by trade_id |
| high_price, low_price | numeric | USD | non-additive: max, min |

VWAP = `notional / volume` at query time, never stored or averaged.

| Promise | Value |
|---|---|
| Closed period | day D is stream-final at D+1 00:10 UTC; a correction restates in place (de-design rule 7 flip: nobody files on closed totals) |
| As-reported | `ops.recon_diff` is the audit record: `stream_row` is the served row before a correction (query in `interfaces.md`) |
| As-of | `select product_id, trade_count, volume, notional from serve.agg_1d where day = :d order by product_id` |
| Restatement window | as far back as `trades` still holds the day (retention -1; the oracle refuses a day whose log start was trimmed) |
| Who is told | `ops.alert` row `restatement` (warn) per corrected day |
| Reconciliation | Spark recompute per (product, minute); independent Coinbase REST oracle (M3.2) |
| On a failed check | fail open: rows stay served, the diff is recorded, a page alert fires on bug kinds |
| Irreversible sinks, open questions | none; the demo owner is the consumer |

Probe (revision 1, scratch `postgres:17.12`, session zone Asia/Kolkata, real REST trades): the DDL applied (exit 0);
ETH-USD 07:32 went in as a stream row missing trade 863066251, then as a batch correction. As-reported returned
`stream_behind | stream_row trade_count 36, volume 14.34132356, notional 20926.6884343194000000`; as-of for
`day = 2026-12-12` returned `37 | 14.34161532 | 20927.1141442530000000`; a stale 36 replay did `INSERT 0 0`.

## 14. First slice and acceptance

Slice: 10 min of captured live trades (`data/capture/*.jsonl`) -> `ingest replay` -> `trades` -> Flink -> `agg_1m`
-> serve -> `serve.agg_1m`. Accept when the rows equal an independent Python recompute of the capture (`except` both
ways, one minute hand-checked; worked minute in `interfaces.md`) and `window_contiguity`, `trade_id_gap`,
`scale_overflow` return 0 rows.

## 15. One-way doors and deviations

ADR proposed; two-vendor review (lesson I-002). One-way doors: `trades` partition count and the frozen
product-to-partition table (a change breaks per-product order), the `agg_1m` schema and `serve.agg_1m` key, max
parallelism 128 and operator uids, transactional id prefixes, `trade_count` as the version, `numeric` money.
Deviations from lead decisions, for the lead to rule on: (1) transactional ingest (section 4); (2) `trade_count` as
the revision (section 6); (3) a third small process `watch`, since a monitor inside serve dies with it; (4) `agg_1m`
and `trades_late` on 1 partition, since PyFlink cannot set a sink partitioner (F15).

## Changes in revision 1 (rulings: `ledger/reviews/M0.3-rulings.md`)

- N1/O9-T1: s3 `trades` row, s4 Hop 1, s10 T1, s15; `interfaces.md` partition table. O5, O9: s10.
- N2+O1: s4 Hop 1 (tail rebuild, ascending exact-count fill, exit on abort, `last_match` seed), crash table row.
- N3: s5 (record timestamp = event time, no Python assigner, `parse-trade` assert); `interfaces.md` topics, Flink.
- N4: s5 idleness 10 s and latency budget, s8 latency row. N8: s11 serve lag. N9: s11 freshness and dq rows.
- N5/O6, O8: s4 Hop 3 (batch collapse, key order, `auto.offset.reset=error`, advisory lock), s10 T10.
- N6, O10: s4 Hop 4 and s7 steps 1, 2, 5 (gate, `--cutoff`, retention refusal, `run_id`), s3 recon row.
- N7/O3: s4 Hop 2 (TV2 spike gate), s10 T3. O4: s4 Hop 2 and crash table (cancel-resume, JobManager kill).
- N10/O7: s6, s13 (`agg_1d.day`, trade-id open/close, `agg_1d_reported` cut, probe rerun). O2: s6, s11, s10 T5.
