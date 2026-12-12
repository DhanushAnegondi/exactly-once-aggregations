# DE-05 interfaces

The contract parallel builders code against. Why each choice was made is in `docs/design.md`. Changing a name, key,
type or partition count here is a one-way door. It goes back to the architect, never into a builder's diff.
Card ids (F, K, C, S, P) point to `docs/sources/`; "unverified" marks what no card settles.

## Kafka topics

The broker is `apache/kafka:4.4.0`, single node KRaft (K1, K2). Single-node overrides:
`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`, `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1`, and
`KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1` (K3). `transaction.max.timeout.ms` stays at its default, 900000 (K4).
Transaction version stays 2 (the 4.4 default) unless the M1.4 spike pins `transaction.version=1` (design s4).
`make topics` creates the topics; auto-create is off (key name unverified).

| Topic | Partitions | Key (UTF-8) | Value | Writer | Reader | Retention | Writer mode |
|---|---|---|---|---|---|---|---|
| `trades` | 6, set explicitly by the table below | `product_id` | trade JSON | ingest | Flink, Spark oracle, obskit | `retention.ms=-1` (the archive the oracle recomputes from) | transactional, `transactional.id=streamagg-ingest` |
| `trades_late` | 1 | none (M1.4 ruling: PyFlink's key schema serializes the whole element; 1 partition) | trade JSON | Flink side output | obskit, correction (dirty days) | `-1` (event-time timestamps: a replayed old capture must not expire on landing) | Flink 2PC, prefix `streamagg-late` |
| `agg_1m` | 1 | none (same ruling; serve keys by payload) | agg JSON | Flink window | serve | `-1` (same reason) | Flink 2PC, prefix `streamagg-agg1m` |

`trades` partitions, frozen (ingest passes the partition; the default hash partitioner is never used):

| Partition | 0 | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|---|
| `product_id` | `BTC-USD` | `ETH-USD` | `SOL-USD` | `XRP-USD` | `DOGE-USD` | `LTC-USD` |

Every `trades` record's Kafka timestamp (CreateTime) is its `time` floored to ms. All readers use
`isolation.level=read_committed`, set explicitly in every client (K5, P5). Replication factor is 1
and `cleanup.policy=delete`. Values are UTF-8 JSON objects with no extra fields. Decimals are strings in plain
notation, never exponent form and never JSON numbers. Instants are ISO 8601 UTC with a `Z` suffix.

### trade (topics `trades`, `trades_late`)

| Field | Type | Rule | Reader |
|---|---|---|---|
| `product_id` | string | one of `PRODUCTS` | all |
| `trade_id` | int64 | Coinbase id; per product +1 each record in `trades` | Flink (open, close, first, last), oracle, dq |
| `price` | decimal string | > 0, as Coinbase sent it | Flink, oracle |
| `size` | decimal string | > 0, as Coinbase sent it | Flink, oracle |
| `time` | string, ISO 8601 UTC, microseconds | the event time; floored to ms it is the record timestamp | Flink (via record timestamp), oracle |
| `received_at` | string, ISO 8601 UTC, microseconds | ingest wall clock when the trade reached ingest | obskit lateness percentiles |
| `src` | string enum `ws`, `rest`, `replay` | how ingest got it | obskit fill count, drill T6 |

Example: a real trade, fetched from REST on 2026-12-12.
```json
{"product_id": "ETH-USD", "trade_id": 863066251, "price": "1459.11000000", "size": "0.00029176", "time": "2026-12-12T07:32:01.087168Z", "received_at": "2026-12-12T07:42:12.012256Z", "src": "rest"}
```
`trades_late` carries the same object, unchanged, for a trade that arrived when the watermark had already passed
its window end + 10 min.

### agg (topic `agg_1m`, one record per window fire)

| Field | Type | Rule |
|---|---|---|
| `product_id` | string | key |
| `window_start` | string, ISO 8601 UTC, whole minute | window is `[window_start, window_start + 1 min)` |
| `trade_count` | int | >= 1; also the version: it rises strictly per fire |
| `volume` | decimal string | sum of `size` |
| `notional` | decimal string | sum of `price * size`, exact |
| `open_price` | decimal string | `price` of the lowest `trade_id` |
| `high_price`, `low_price` | decimal string | max and min `price` |
| `close_price` | decimal string | `price` of the highest `trade_id` |
| `first_trade_id`, `last_trade_id` | int64 | lowest and highest `trade_id`; contiguity check |

Example: computed from the 37 real ETH-USD REST trades of 07:32 UTC, ids contiguous.
```json
{"product_id": "ETH-USD", "window_start": "2026-12-12T07:32:00Z", "trade_count": 37, "volume": "14.34161532", "notional": "20927.1141442530000000", "open_price": "1459.11000000", "high_price": "1459.49000000", "low_price": "1458.99000000", "close_price": "1459.49000000", "first_trade_id": 863066251, "last_trade_id": 863066287}
```
The contract test parses both examples and round-trips them through `streamagg.trade` unchanged.

## Postgres 17 (`sql/001_init.sql`, database `streamagg`)

```sql
create schema if not exists serve;
create schema if not exists ops;

create table serve.agg_1m (
  product_id      text        not null,
  window_start    timestamptz not null,
  trade_count     integer     not null check (trade_count > 0),
  volume          numeric     not null check (volume > 0),
  notional        numeric     not null check (notional > 0),
  open_price      numeric     not null,
  high_price      numeric     not null,
  low_price       numeric     not null,
  close_price     numeric     not null,
  first_trade_id  bigint      not null,
  last_trade_id   bigint      not null,
  source          text        not null check (source in ('stream', 'batch')),
  first_seen_at   timestamptz not null default now(),
  updated_at      timestamptz not null default now(),
  primary key (product_id, window_start),
  check (extract(second from window_start) = 0),
  check (last_trade_id >= first_trade_id),
  check (low_price <= high_price)
);

create table ops.consumer_offset (
  topic        text    not null,
  partition    integer not null,
  next_offset  bigint  not null check (next_offset >= 0),
  primary key (topic, partition)
);
insert into ops.consumer_offset (topic, partition, next_offset) values ('agg_1m', 0, 0);

create table ops.recon_run (
  run_id          text        primary key,
  day             date        not null,
  end_offsets     jsonb       not null,
  windows_batch   integer     not null,
  windows_stream  integer     not null,
  corrected       integer     not null,
  bugs            integer     not null,
  finished_at     timestamptz not null
);

create table ops.recon_diff (
  run_id        text        not null references ops.recon_run (run_id),
  product_id    text        not null,
  window_start  timestamptz not null,
  kind          text        not null check (kind in
                  ('missing_in_stream', 'stream_behind', 'stream_ahead', 'value_mismatch', 'extra_in_stream')),
  stream_row    jsonb,
  batch_row     jsonb,
  primary key (run_id, product_id, window_start)
);

create table ops.metric (
  name         text             not null,
  labels       jsonb            not null default '{}',
  observed_at  timestamptz      not null,
  value        double precision not null,
  primary key (name, labels, observed_at)
);

create table ops.alert (
  alert_id   bigint      generated always as identity primary key,
  raised_at  timestamptz not null,
  name       text        not null,
  labels     jsonb       not null default '{}',
  state      text        not null check (state in ('firing', 'resolved')),
  severity   text        not null check (severity in ('warn', 'page')),
  value      double precision,
  threshold  double precision,
  message    text        not null
);
create index alert_name_raised on ops.alert (name, raised_at);

create view serve.agg_1h as
select product_id,
       date_trunc('hour', window_start, 'UTC') as hour_start,
       sum(trade_count) as trade_count,
       sum(volume) as volume,
       sum(notional) as notional,
       (array_agg(open_price order by first_trade_id))[1] as open_price,
       max(high_price) as high_price,
       min(low_price) as low_price,
       (array_agg(close_price order by last_trade_id desc))[1] as close_price,
       min(first_trade_id) as first_trade_id,
       max(last_trade_id) as last_trade_id
from serve.agg_1m
group by product_id, date_trunc('hour', window_start, 'UTC');

create view serve.agg_1d as
select product_id,
       (window_start at time zone 'UTC')::date as day,
       sum(trade_count) as trade_count,
       sum(volume) as volume,
       sum(notional) as notional,
       (array_agg(open_price order by first_trade_id))[1] as open_price,
       max(high_price) as high_price,
       min(low_price) as low_price,
       (array_agg(close_price order by last_trade_id desc))[1] as close_price,
       min(first_trade_id) as first_trade_id,
       max(last_trade_id) as last_trade_id
from serve.agg_1m
group by product_id, (window_start at time zone 'UTC')::date;
```

Write rules:
- serve and the correction upsert `serve.agg_1m` on `(product_id, window_start)`. Every column is set from the
  message, `updated_at = now()`, and `first_seen_at` is left alone. The guard is
  `where excluded.trade_count > serve.agg_1m.trade_count`.
- serve collapses each poll batch to the highest `trade_count` per `(product_id, window_start)` and upserts in that
  key order. Rows whose `trade_count` equals the stored row's but differ in any value column add to the
  `serve_version_conflict` count in `ops.metric`, and so do equal-count rows with different values inside one poll
  batch (counted before the collapse; one summed metric row per batch).
- serve holds `pg_try_advisory_lock(hashtext('streamagg-serve'))` for its session; it exits 69 (EX_UNAVAILABLE) when that returns false, so `restart: on-failure` retries it until the lock frees.
- serve advances `ops.consumer_offset` in the same transaction with `... and next_offset = :expected`. Zero rows
  updated means abort.
- `first_seen_at` and `updated_at` are audit columns, read by the latency curve and freshness only. Every
  stream-against-batch diff excludes them, along with `source`.
- `ops.recon_diff.stream_row` and `batch_row` use the agg JSON field names.
- obskit deletes `ops.metric` rows older than 14 days.
- `date_trunc(..., 'UTC')` and `at time zone 'UTC'` keep the rollups independent of the session `TimeZone`
  (Postgres form not in a card; the M1.2 migration run settles it).

Contract queries (design section 13):
- As-reported (served row before each correction of day D): `select d.product_id, d.window_start, d.kind,
  d.stream_row, d.batch_row from ops.recon_diff d join ops.recon_run r on r.run_id = d.run_id where r.day = :d
  order by r.finished_at, d.run_id, d.product_id, d.window_start`.
- As-of: `select product_id, trade_count, volume, notional from serve.agg_1d where day = :d order by product_id`.

dq checks (`dq/checks/<name>.sql`) each return violating rows; a check fails on any row. They read no wall clock,
so a replayed capture passes them; freshness lives in obskit.

| Check | Returns |
|---|---|
| `window_contiguity` | windows where `trade_count <> last_trade_id - first_trade_id + 1` |
| `trade_id_gap` | consecutive windows per product where `first_trade_id <> previous last_trade_id + 1` |
| `scale_overflow` | rows where `scale(volume) > 8` or `scale(notional) > 16` (Spark reads price and size as `DecimalType(18,8)`) |
| `ohlc_bounds` | rows where open or close is outside `[low_price, high_price]` |
| `notional_bounds` | rows where `notional` is outside `[volume * low_price, volume * high_price]` |
| `recon_counts` | `ops.recon_run` rows whose `corrected` / `bugs` differ from the counts of their `ops.recon_diff` kinds |
| `correction_lost` | corrected diff rows whose window in `serve.agg_1m` does not carry the batch values |

## Environment variables

| Name | Default | Used by | Second value (why it is config) |
|---|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | ingest, serve, obskit, oracle, Flink job | `kafka:19092` inside compose |
| `PG_DSN` | `postgresql://streamagg@localhost:5432/streamagg` | serve, obskit, dqkit, oracle | `postgres:5432` inside compose; CI service |
| `PGPASSWORD` | from `.env` (git-ignored) | libpq | - |
| `PRODUCTS` | `BTC-USD,ETH-USD,SOL-USD,XRP-USD,DOGE-USD,LTC-USD` | ingest subscribes to these; partition from the frozen table | subset in drill T1 |
| `COINBASE_WS_URL` | `wss://ws-feed.exchange.coinbase.com` (C1) | ingest | fake feed in tests |
| `COINBASE_REST_URL` | `https://api.exchange.coinbase.com` (C6) | ingest, M3.2 oracle | fake server in tests |
| `CAPTURE_DIR` | `data/capture` | ingest live (capture on), replay | - |
| `FLINK_REST_URL` | `http://localhost:8081` (port unverified) | obskit | `http://jobmanager:8081` in compose |
| `CHECKPOINT_INTERVAL_MS` | `30000` | Flink job | 5000, 10000, 60000 for the latency curve |
| `SINK_TXN_TIMEOUT_MS` | `900000` | Flink job | 60000 in drill T3 |
| `DQ_CHECKS_DIR` | `dq/checks` | dqkit | test fixtures dir |
| `OBS_WEBHOOK_URL` | empty (off) | obskit | a local receiver in tests |
| `OBS_INTERVAL_S` | `10` | obskit watch | 1 in tests |

Constants, not config: topic names, the 1-minute window, 2 s out-of-orderness, 10 s idleness, 600000 ms allowed
lateness, max parallelism 128, the product-to-partition table, the transactional ids and prefixes, the operator uids `src-trades`, `parse-trade`,
`win-agg-1m`, `to-json-agg`, `sink-agg-1m`, `to-json-late` and `sink-trades-late`.

## Python layout (Python 3.12 on the host and app image; the Flink image's Python is unverified, F2 needs 3.9-3.12)

| Path | Responsibility |
|---|---|
| `src/streamagg/trade.py` | parse and serialize trade and agg JSON (`Decimal`, UTC); shared by every unit below |
| `src/streamagg/ingest.py` | websocket, heartbeat gap check, ascending exact-count REST fill, transactional produce to the frozen partition with record timestamp, exit on abort, tail rebuild, capture, replay with `--hold` (refuses unless `trades` is empty) |
| `src/streamagg/flink_job.py` | PyFlink graph: source from earliest, watermark strategy without timestamp assigner, timestamp assert, window aggregate, late side output, two EXACTLY_ONCE sinks |
| `src/streamagg/serve.py` | advisory lock, `read_committed` consumer, batch collapse, guarded upsert, version-conflict count and fenced offset in one transaction |
| `src/streamagg/spark_oracle.py` | readiness gate, batch recompute of a UTC day up to the cutoff, diff, `--apply` correction in one transaction |
| `src/obskit/flink.py` | Flink REST: checkpoints, watermarks, job status, vertex metrics |
| `src/obskit/kafka.py` | serve lag by `read_committed` probe from `next_offset`, log end minus LSO |
| `src/obskit/checks.py` | heartbeat id gap, id contiguity, live freshness per product (a product with no row is stale) |
| `src/obskit/alert.py` | `ops.metric` writes, alert state changes to `ops.alert`, log and webhook |
| `src/obskit/__main__.py` | `obskit watch` loop |
| `src/dqkit/runner.py`, `__main__.py` | run every `*.sql` in `DQ_CHECKS_DIR`; exit 1 on any violating row |
| `dq/checks/*.sql` | the checks above |
| `sql/001_init.sql` | the DDL above |
| `tests/unit/test_<module>.py`, `tests/integration/` | unit tests per module; integration against compose Kafka and Postgres |
| `scripts/chaos.py`, `scripts/drill.py` | 20-kill chaos run; drills T1-T5 by name |
| `docker/flink/Dockerfile`, `docker/app/Dockerfile`, `docker-compose.yml`, `Makefile`, `pyproject.toml` | runtime |

Entry points (`pyproject.toml` scripts):
- `streamagg-ingest live|replay --file F [--hold PRODUCT=SECONDS]`
- `streamagg-serve`
- `obskit watch`
- `dqkit run`

The Flink job is submitted with `flink run --python src/streamagg/flink_job.py --pyFiles src --jarfile
flink-sql-connector-kafka-5.1.0-2.3.jar` (F3, F21). The oracle runs as `spark-submit --packages
org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5 src/streamagg/spark_oracle.py --day YYYY-MM-DD [--cutoff ISO] [--apply]` (S1).

Flink settings, in the image config or the job:

| Setting | Value |
|---|---|
| `state.backend.type` | `rocksdb` |
| `execution.checkpointing.incremental` | `true` |
| `execution.checkpointing.dir` | `file:///flink/checkpoints` |
| `execution.checkpointing.savepoint-dir` | `file:///flink/savepoints` |
| `execution.checkpointing.externalized-checkpoint-retention` | `RETAIN_ON_CANCELLATION` |
| `execution.checkpointing.num-retained` | `2` |
| `pipeline.max-parallelism` | `128` |
| source start, fresh submit | `KafkaOffsetsInitializer.earliest()` |
| watermarks | `for_bounded_out_of_orderness(2 s).with_idleness(10 s)`, no timestamp assigner |
| checkpoint interval | from env |
| checkpoint timeout | 2 min (key unverified) |

All keys come from F18. Source property: `isolation.level=read_committed`. Whether `KafkaSourceBuilder` has
`set_property` in Python is unverified; the M1.4 spike settles it. Sink property: `transaction.timeout.ms` from env,
through `set_property` (F15).

## Makefile targets

| Target | Does |
|---|---|
| `up`, `down` | start or stop compose: kafka, jobmanager, taskmanager, postgres, ingest, serve, watch |
| `topics`, `migrate` | create the three topics; apply `sql/*.sql` |
| `job`, `job-stop`, `job-resume` | submit the Flink job (`CHECKPOINT=` passes `flink run -s`), refusing without it while a retained checkpoint exists; stop with savepoint (F22, no `--drain`); resume `--fromSavepoint` |
| `capture MIN=10`, `replay FILE= HOLD=` | capture live trades to `CAPTURE_DIR`; replay a capture through ingest, refusing while the ingest service runs |
| `oracle DAY= [CUTOFF=]`, `correct DAY= [CUTOFF=]` | Spark diff, exit 1 on any diff; Spark `--apply` |
| `dq` | `dqkit run` |
| `lint`, `test`, `test-int`, `check` | ruff; unit tests; integration tests; lint + unit + dq |
| `chaos N=20`, `drill NAME=T1..T5`, `latency-curve` | failure runs and the checkpoint-interval curve (5, 10, 30, 60 s) |

## Containers

| Service | Image | Ports | Volume | Limit |
|---|---|---|---|---|
| kafka | `apache/kafka:4.4.0` | 9092 | `kafka-data` | 1.0 GB |
| jobmanager | `streamagg/flink:2.3.1`: `flink:2.3.1-scala_2.12-java17` + python3 + `apache-flink==2.3.1` + connector jar (F1, F3, F23) | 8081 | `flink-state` at `/flink` | 1.2 GB |
| taskmanager | `streamagg/flink:2.3.1` | - | `flink-state` at `/flink` | 2.5 GB |
| taskmanager-standby | `streamagg/flink:2.3.1`, profile `drill` | - | `flink-state` | 2.5 GB |
| postgres | `postgres:17.12` (DDL above applied on it, 2026-12-12) | 5432 | `pg-data` | 0.5 GB |
| ingest, serve, watch | `streamagg/app`: python 3.12, `confluent-kafka==2.16.2` (P1), psycopg 3 and websockets (versions unverified) | - | `./data` (ingest) | 0.25 GB each |
| spark | `spark:4.0.5-scala2.13-java17-python3-ubuntu` (S5), run on demand | - | `./src` read-only | 3.0 GB |
