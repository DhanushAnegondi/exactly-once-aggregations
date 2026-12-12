# Figure captions and sources

Style: `docs/style/figure-style.md` (Grootendorst harness article). Light theme, white canvas, Geist stands in for Inter (Inter not installed), JetBrains Mono for code. Logos from the stack-diagram `fetch_icons.py` (svgl / gilbarbara).
Every label below traces to the cited line; design.md section numbers are for the rationale.

## stack.html / stack.png: as-built stack
- Coinbase websocket and REST: `src/streamagg/ingest.py:439` (wss://ws-feed.exchange.coinbase.com), `:441` (api.exchange.coinbase.com).
- ingest, one transaction per 250 ms: `ingest.py:42` (BATCH_S), `:196-213` (commit), `:286` (init_transactions); service `docker-compose.yml:152-155`.
- Kafka `trades` 6 partitions, `trades_late` and `agg_1m` 1 partition each: `docker-compose.yml:84`; product to partition table `src/streamagg/trade.py:9-16`; image `docker-compose.yml:47-48`.
- Flink job, PyFlink 2.3.1, RocksDB, checkpoint 30 s: `docker-compose.yml:4,17`; `src/streamagg/flink_job.py:68`; sinks EXACTLY_ONCE (2PC) `flink_job.py:46-60,95-106`.
- Checkpoint volume `flink-state`: `docker-compose.yml:7,19-20,186-189`.
- serve, read_committed, guarded upsert, one txn: `src/streamagg/serve.py:149`, `:29-40`, `:165-167`; service `docker-compose.yml:157-159`.
- Postgres 17.12 and tables: `docker-compose.yml:113-114`; `sql/001_init.sql:4` (serve.agg_1m), `:25` (consumer_offset), `:33,44` (recon_run, recon_diff), `:55,63` (metric, alert), `:76,91` (agg_1h, agg_1d views).
- Spark oracle reads `trades` read_committed, writes recon rows and batch upserts: `src/streamagg/spark_oracle.py:162-171,216-273,118-159`; service `docker-compose.yml:165-184`.
- obskit watch every 10 s polling Flink REST, Kafka, Postgres into ops.metric and ops.alert, webhook: `src/obskit/__main__.py:170,185-189`, `:99-129`; `src/obskit/alert.py:203-211`; service `docker-compose.yml:161-163`.
- dqkit run over `dq/checks/*.sql`, writes `dq_violations` to ops.metric: `src/dqkit/runner.py:40-48`, `src/dqkit/__main__.py:25-28`.
- CI: `.github/workflows/ci.yml:17` (ubuntu-latest), `:23-37` (postgres:17.12, apache/kafka:4.4.0 services), `:69-72` (uv sync, ruff, pytest unit, pytest integration).

## fig-1-hops: exactly once, hop by hop
- Hop 1 invariant and skip/fill rule: `ingest.py:132,134`; commit unit `ingest.py:42,200-209`; `docs/design.md` section 4 hop 1.
- Hop 2: `flink_job.py:56,68`; `docs/design.md` section 4 hop 2.
- Hop 3: `serve.py:45-48,94-99,165-167`; `docs/design.md` section 4 hop 3.
- Hop 4: `spark_oracle.py:64-70,118-159`; `docs/design.md` section 4 hop 4.

## fig-2-checkpoint-2pc: barrier and two-phase commit
- Checkpoint interval and EXACTLY_ONCE sinks: `flink_job.py:68`, `:56-58`. Source read_committed: `flink_job.py:76`.
- The sequence (barrier, snapshot, pre-commit, notify complete, commit) is Flink's two-phase-commit sink protocol, from `docs/design.md` section 4 hop 2 and the F15/F16 cards in `docs/sources/`; the job code configures it (`flink_job.py:56-58`) and does not implement it, so the message order is from those sources, not from a line here.
- Reader visibility: `serve.py:149` (isolation.level read_committed).

## fig-3-event-time: event time, watermark, lateness
- Watermark 2 s bound and 10 s idleness: `flink_job.py:79-81`. Allowed lateness 600000 ms: `flink_job.py:29,89`. Late side output to `trades_late`: `flink_job.py:90,100-106`. 1-minute tumbling by event time, keyed by product: `flink_job.py:87-88`.
- Event time = record timestamp = trade time: `ingest.py:205-208` (timestamp=timestamp_ms), `flink_job.py:36`.
- Segment outcomes (join, re-fire, side output) follow `docs/design.md` section 5; the three cases are by watermark position at arrival.

## fig-4-serve-txn: the serve transaction
- Advisory lock: `serve.py:134-137`. consume 500 / 1.0 s: `serve.py:129-130,158`. Isolation, offset reset: `serve.py:149,151`.
- Collapse: `serve.py:55-64`. Guarded upsert: `serve.py:29-40` (guard at `:39`). Offset compare-and-set: `serve.py:45-48,94-99`. One transaction: `serve.py:165-167`. Fenced exit 75: `serve.py:181-183`.

## fig-5-late-correction: late path and Spark correction
- Gate (watermark past cutoff, serve caught up, retention): `spark_oracle.py:91-114,209-214,310-322`; exit codes `:24`.
- Recompute (read_committed, duplicates and rejects refuse): `spark_oracle.py:216-273`.
- Diff kinds and corrected set: `spark_oracle.py:23,73-88`; bug kinds raise `recon_bug` page: `:153`.
- Apply in one transaction, `run_id` insert-or-nothing: `spark_oracle.py:64-70,118-159`; `--apply` flag `:329`.
