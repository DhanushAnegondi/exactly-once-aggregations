# Figure captions and sources

Style: `docs/style/figure-style.md` (Grootendorst harness article). Light theme, white canvas. Inter 4.1 (OFL, official rsms/inter release, files and LICENSE in `docs/style/fonts/`) is embedded as @font-face in every figure; JetBrains Mono for code and ids. Logos from the stack-diagram `fetch_icons.py` (svgl / gilbarbara). Smallest text: 20 px labels, 18 px code, at the 1456 px canvas.
Every label below traces to the cited line; design.md section numbers are for the rationale.

## stack.html / stack.png: as-built stack
- Coinbase websocket and REST: `src/streamagg/ingest.py:439` (wss://ws-feed.exchange.coinbase.com), `:441` (api.exchange.coinbase.com).
- ingest, one transaction per 250 ms flush (split at 50,000 records): `ingest.py:42` (BATCH_S), `:196-213` (commit), `:286` (init_transactions); service `docker-compose.yml:160-163`.
- Kafka `trades` 6 partitions, `trades_late` and `agg_1m` 1 partition each: `docker-compose.yml:84`; product to partition table `src/streamagg/trade.py:9-16`; image `docker-compose.yml:47-48`.
- Flink job, PyFlink 2.3.1, RocksDB, checkpoint 30 s: `docker-compose.yml:4,17`; `src/streamagg/flink_job.py:68`; sinks EXACTLY_ONCE (2PC) `flink_job.py:46-60,95-106`.
- Checkpoint volume `flink-state`: `docker-compose.yml:7,19-20,194-197`.
- serve, read_committed, guarded upsert, one txn: `src/streamagg/serve.py:149`, `:29-40`, `:165-167`; service `docker-compose.yml:165-167`.
- Postgres 17.12 and tables: `docker-compose.yml:121-122`; `sql/001_init.sql:4` (serve.agg_1m), `:25` (consumer_offset), `:33,44` (recon_run, recon_diff), `:55,63` (metric, alert), `:76,91` (agg_1h, agg_1d views).
- Spark oracle reads `trades` read_committed, writes recon rows and batch upserts: `src/streamagg/spark_oracle.py:162-171,216-273,118-159`; service `docker-compose.yml:173-192`.
- obskit watch every 10 s: interval `src/obskit/__main__.py:170`; reads Flink REST `:91-102` (arrow "REST"), Kafka `:117-125` (arrow "poll"), Postgres `:132`; writes ops.metric and ops.alert (arrow "polls, writes"); webhook posts once and logs a failure, no retry: `src/obskit/alert.py:202-207` ("one try, no retry"); service `docker-compose.yml:169-171`.
- Spark gate reads the Flink watermark over REST (arrow "REST watermark"): `src/streamagg/spark_oracle.py:91-113,311`.
- Layout: the chain Coinbase, ingest, Kafka, Flink, Kafka, serve, Postgres runs top to bottom; tabs under a core box are the partitions, state backend and checkpoint interval (`docker-compose.yml:4,17,84`, `flink_job.py:68`); `agg_1h` and `agg_1d` are views, shown as "(view)" (`sql/001_init.sql:76,91`).
- dqkit run over `dq/checks/*.sql`, writes `dq_violations` to ops.metric: `src/dqkit/runner.py:40-48`, `src/dqkit/__main__.py:25-28`.
- CI: `.github/workflows/ci.yml:17` (ubuntu-latest), `:23-37` (postgres:17.12, apache/kafka:4.4.0 services), `:69-73` (uv sync, ruff check, ruff format --check, pytest unit, pytest integration).

## fig-1-hops: exactly once, hop by hop
- Hop 1 invariant ("no gap, no repeat") and skip/fill rule: `ingest.py:132,134`; commit unit `ingest.py:42,200-209`; `docs/design.md` section 4 hop 1.
- Hop 2: `flink_job.py:56,68`; `docs/design.md` section 4 hop 2.
- Hop 3: `serve.py:45-48,94-99,165-167`; `docs/design.md` section 4 hop 3.
- Hop 4: only the correction kinds are applied (`spark_oracle.py:23` CORRECTED, `:122` filter); bug kinds are recorded in `ops.recon_diff` and paged (`:153`), never upserted; all of it only in an `--apply` run, one transaction keyed by run_id `:64-70,118-159`; `docs/design.md` hop 4 paragraph (line 96-100).

## fig-2-checkpoint-2pc: barrier and two-phase commit
- Checkpoint interval and EXACTLY_ONCE sinks: `flink_job.py:68`, `:56-58`. Source read_committed: `flink_job.py:76`.
- The sequence is Flink's two-phase-commit sink protocol, from `docs/design.md` section 4 hop 2 and the F15/F16 cards in `docs/sources/`; the job code configures it (`flink_job.py:56-58`) and does not implement it, so the message order is from those sources, not from a line here. The sink transaction is open since checkpoint N-1 and records are written into it all along (first arrow, red chip "invisible to read_committed"); the barrier triggers flush and pre-commit; commit follows checkpoint N complete; "records visible" is the state after commit, not a push.
- Reader: serve polls agg_1m with isolation.level read_committed: `serve.py:149` (isolation), `:158` (consume).

## fig-3-event-time: event time, watermark, lateness
- Watermark 2 s bound and 10 s idleness: `flink_job.py:79-81`. Allowed lateness 600000 ms: `src/streamagg/timing.py:2`, imported `flink_job.py:18`, used `:89`. Late side output to `trades_late`: `flink_job.py:90,100-106`. 1-minute tumbling by event time, keyed by product: `flink_job.py:87-88`.
- Event time = record timestamp = trade time: `ingest.py:205-208` (timestamp=timestamp_ms), `flink_job.py:36`.
- Cards (joins, re-fires, side output) and the three segments follow `docs/design.md` section 5; the three cases are by watermark position at arrival.

## fig-4-serve-txn: the serve transaction
- Advisory lock, once at start on the autocommit connection, before the consumer and outside `conn.transaction()`: `serve.py:133-137` (a second serve returns "skipped", `:137`).
- consume 500 / 1.0 s is outside the transaction: `serve.py:158`; decode `:102-111`. Isolation, offset reset: `serve.py:149,151`.
- Inside `conn.transaction()` (`serve.py:165-167`): collapse `:55-64` (called from `write_aggs`, `:67`), guarded upsert `:29-40` (guard at `:39`), offset compare-and-set `:45-48,94-99`. Fenced rollback, exit 75: `serve.py:181-183`.

## fig-5-late-correction: late path and Spark correction
- Late path: Flink side output `flink_job.py:90,100-106`; `trades_late` makes a day dirty and is not read for values, `trades` holds every trade: `docs/design.md:45,175`. No code reads `trades_late` to choose the day: the operator passes `--day D` (`spark_oracle.py:339`), so that arrow is dashed.
- Gate (watermark past cutoff, serve caught up, retention): `spark_oracle.py:91-114,309-322`; Refused exit codes 2 and 3 `:24,313,318,322`.
- Recompute (read_committed; duplicate or rejected records refuse with exit 4, `REJECTED`): `spark_oracle.py:24,216-273`.
- Diff kinds and corrected set: `spark_oracle.py:23,73-88`. Only `missing_in_stream` and `stream_behind` are upserted (`:122,139-150`); `stream_ahead`, `value_mismatch`, `extra_in_stream` are written to `ops.recon_diff` (`:133-138`) and raise the `recon_bug` page (`:153`), never applied. Both writes are inside `apply()`, so they happen only in an `--apply` run; a dry run prints the diffs.
- Apply in one transaction, `run_id` insert-or-nothing, tables written (`ops.recon_run`, `ops.recon_diff`, `serve.agg_1m`, `ops.alert`): `spark_oracle.py:64-70,118-159`; `--apply` flag `:329,341` (steps 1-3 run without it).
