# replay-engine: idempotent backfill and replay on real public data

`replay-engine` loads two public APIs into Postgres with Airflow 3 and PySpark. On the 91 days of Q1 2024 it shows that a rerun (weather, quakes and marts) or a replay from raw files with the network cut (weather, quakes and marts, see [Caveats](#caveats) for the scope) leaves each day's hash unchanged. The hash is sha256 over business-column text, not table bytes; see [Caveats](#caveats). It runs on one laptop with `make up`, which writes `.env` from `.env.example` (plus `AIRFLOW_UID`) if it is missing, creates `data/` and `logs/`, then runs `docker compose up -d --build --wait`.

Three DAGs do the work. `weather_hourly` loads Open-Meteo ERA5 hourly weather for 10 cities. `quake_events` merges USGS
earthquake events by event id, and the newer revision wins. `daily_marts` aggregates both with Spark. Each day is one
task pair for weather and quakes (`daily_marts` has only `load`): `land` (API to a content-addressed file) and `load` (stage, audit and publish under the job's advisory locks: one per weather day, one global for quakes, three for a marts day; the publish commits with its `partition_hash` and `run_log` rows in one transaction). Nothing reaches
a reader before its audit passes. `scripts/backfill.py` plans the backfill, reruns and replays on top of
`airflow backfill create`.

It follows the DE Proving Ground spec de-04, cut down as described in [PLAN.md](PLAN.md). Where the README and the plan
differ, the [Not built](#not-built) section says so.

## Caveats

Read these before the numbers.

- **"Byte-identical" means equal sha256 over business-column text, not equal table bytes.** The hash functions
  (`ops.weather_hourly_hash` and three more) format each row explicitly, sort by each table's key (only the text key, quake `event_id`, needs `collate "C"`), and hash the
  text ([design.md](docs/design.md), determinism rule 6). Postgres page layout, row order on disk and the audit columns
  are never hashed. The hash does react to a real change: one temperature moved by 0.1 changed the snapshot hash, and
  the change was rolled back ([03-rerun.md](docs/evidence/M3.1/03-rerun.md)).
- **Replay makes zero API calls: measured with the network cut (M5).** The containers ran on an internal Docker network with no
  route out; a probe from inside got `ConnectError ... Temporary failure in name resolution`. D1 rebuilt 3 days (2024-01-15..17) of
  weather, quakes and marts into an empty scratch database from 6 raw files, and all 12 (table, day) hashes and row counts equalled
  the warehouse's ([D1](docs/evidence/M5/D1-offline-replay.md)). D7a replayed 7 days through real Airflow with the internet cut:
  four `backfill.py --replay` steps, each `7 success, 0 failed`, snapshot and 28 per-day hashes unchanged, `raw.landed_file` 186
  before and after, no new file under `data/raw` ([D7a](docs/evidence/M5/D7a-airflow-offline-replay.md)). The 91-day M3.1 replay
  itself was still not network-cut: there only the skipped `land` tasks and the unchanged file count were seen
  ([04-replay.md](docs/evidence/M3.1/04-replay.md)). A rerun also reads the existing raw file, so rerun and replay share the same `load` path.
- **Replay scope.** The 91-day M3.1 replay covered weather and marts into a populated warehouse. In M5 an empty-core replay ran for
  3 days (D1, scratch database) and a populated-warehouse replay for 7 days with quakes (D7a); neither covers the full quarter. A replay
  into an emptied core also needs `truncate ops.applied_file` ([runbook](docs/runbook.md)).
- **Crash recovery is mostly Airflow's own.** After a scheduler kill, the restarted scheduler resumed the backfill by
  itself. Evidence is two manual drills ([05-chaos.md](docs/evidence/M3.1/05-chaos.md)) plus two automated crash tests in
  [tests/integration/test_drills.py](tests/integration/test_drills.py), which stop a weather `load` after publish and before commit at the job level, without Airflow: three cases terminate its Postgres backend or raise `KeyboardInterrupt` (the file's third test is the empty-weather-day audit, not a crash). In the first drill no `load` was in flight at the
  kill, so it does not prove the in-flight case. The second drill covers marts only, one run.
- **The independent oracle is a sample.** It compared 6 of 910 weather city-days and 3 of 91 quake days against the live
  APIs, with 0 unexplained differences ([oracle.md](docs/evidence/M3.2/oracle.md)). It is not a full comparison.
- **CI covers the code, not the live stack.** The first GitHub run ([run 48937291234](https://github.com/DhanushAnegondi/replay-engine/actions/runs/48937291234), commit `f1ffa83`) passed both
  jobs: ruff, 190 unit + integration tests against a Postgres service, then 15 DAG and 5 Spark tests on the compose stack.
  It runs no backfill, drill or live API call; those are the evidence files ([ci.yml](.github/workflows/ci.yml)).
- **Everything ran on one machine.** Local Docker, keyless free APIs, no cloud. Timings below are laptop timings.

Known issues, all open:

| Issue | Effect | Workaround |
|---|---|---|
| R18: if `raw.landed_file` is rebuilt by `adopt` from disk, `landed_at` follows file-name order | A day with two weather files may pick by name, not by landing order | Keep `raw.landed_file`. Lifts with a landing sequence kept on disk ([design.md](docs/design.md), R18) |
| Live scheduled runs for 2026-12-10 and 2026-12-11 ended `audit_failed` | ERA5 has a lag of about 5 days, so those days are null and the `not_null` audit blocked them. Marts refused to build | Recover with `--refetch` once the archive has the day ([runbook](docs/runbook.md)). The audit gate working as designed, kept as evidence ([02-backfill.md](docs/evidence/M3.1/02-backfill.md)) |
| `WAREHOUSE_DSN` set on the host with the compose hostname (`postgres`) crashes `backfill.py` | The upstream-gate query cannot resolve the name | Unset it on the host. The script then reads the warehouse through `docker compose exec`. Reported by the lead; no capture is filed |
| `unpause` starts the live schedule | Airflow runs a backfill only on an unpaused DAG. The scheduler may create one live run when it unpauses. Drill D saw none | `backfill.py` pauses the DAG again once the step ends, if it found it paused. It does not pause after a timeout or an `AlreadyRunningBackfill` exit, because runs are still active |

## Demo

[scripts/demo.sh](scripts/demo.sh) reruns and then replays 3 days of `weather_hourly` on the running stack. It prints the
four snapshot hashes, `rerun_hash_mismatch`, the per-day pass counts and the raw file count before and after, then
pauses all three DAGs. It needs the Q1 2024 backfill already loaded. The captured run
([docs/demo/transcript.md](docs/demo/transcript.md)) took 3 min 37 s and exited 0. Excerpt:

```text
== 2. rerun: uv run python scripts/backfill.py --dag weather_hourly --from 2024-02-10 --to 2024-02-12 --reprocess completed
weather_hourly 2024-02-10..2024-02-12: 3 success, 0 failed []
daily_marts 2024-02-10..2024-02-12: 3 success, 0 failed []
== 4. replay: uv run python scripts/backfill.py --dag weather_hourly --from 2024-02-10 --to 2024-02-12 --replay
weather_hourly 2024-02-10..2024-02-12: 3 success, 0 failed []
daily_marts 2024-02-10..2024-02-12: 3 success, 0 failed []
== 5. after replay
 core.weather_hourly |             91 | 21840 | d747c0ff284fdc757bc279110f9746c14881e8792542ca73d9121a48cdb63304
-- rerun_hash_mismatch
0
-- land task state of the replay runs (airflow metadata): expect success (adopted from disk, no API call)
 backfill__2024-02-11T00:00:00+00:00 |         13 | success
 backfill__2024-02-12T00:00:00+00:00 |         12 | success
 backfill__2024-02-13T00:00:00+00:00 |         12 | success
== 6. pause all DAGs
daily_marts is_paused=True
quake_events is_paused=True
weather_hourly is_paused=True
```

What the full transcript shows:

| Check | Before | After rerun | After replay |
|---|---|---|---|
| Passes per day, 2024-02-10 / 11 / 12 | 11 / 10 / 10 | 12 / 11 / 11 | 13 / 12 / 12 |
| Distinct hashes per day | 1 / 1 / 1 | 1 / 1 / 1 | 1 / 1 / 1 |
| `rerun_hash_mismatch` | 0 | 0 | 0 |
| `raw.landed_file` rows | 280 | 280 | 280 |
| Four snapshot hashes | start values | equal to start | equal to start |

Source: [docs/demo/transcript.md](docs/demo/transcript.md), the second capture, taken after M5 at revision 19854aa. Since M5 (R22) a replay's `land` does not skip: it adopts the file from disk and ends `success` without an API call, as the last query shows (D7a: 14 `land` task runs (7 weather, 7 quake) ended `success`; the land task log of 2024-01-17 shows about 0.2 s per run, D7a "Land task log" and Unexpected 3). The earlier capture, where those `land` tasks were `skipped` and `raw.landed_file` stayed at 186, is replaced. The warehouse start state differs from it (280 files, `core.quake_event` 6366 rows and a new hash after the M5 refetches); the weather and mart hashes are the same. The `raw.landed_file` count is the same before and after the replay, but this demo does not cut the network: the zero-API-call claim rests on the M5 network-cut runs in [Caveats](#caveats).

The step-by-step walkthrough (land, stage, audit, publish, rerun, replay, equal hashes) is a small HTML page:
[docs/demo/index.html](docs/demo/index.html). GitHub does not render it inline. Open it from a clone, or view the
screenshots below.

![Airflow weather_hourly Dag Runs page filtered to Run After 2024-02-11 to 2024-02-13: 3 Dag Runs, all Backfill runs in state Success with conf replay: true, and the grid at left shows land and load green for all three](docs/img/airflow-weather-hourly-runs.png)

The `weather_hourly` Runs tab, filtered to the three runs the replay step started (start 2026-12-12 05:18). All three are `Success` with conf `replay: true`, and `land` is green (success), not skipped, in the grid. A run id such as `backfill__2024-02-13` is the run for ds 2024-02-12.

![Airflow daily_marts Dag Runs page filtered to Run After 2024-02-11 to 2024-02-13: 3 Dag Runs, Backfill runs in state Success with conf replay: true, and the grid at left shows load green for all three](docs/img/airflow-daily-marts-runs.png)

The `daily_marts` Runs tab, same filter: the three downstream mart runs, each one Spark job, all `Success`.

Screenshots were taken with agent-browser on 2026-12-12 right after the demo run above (revision 19854aa), and are the only images committed
besides the figures. Test output is in [docs/demo/test-output.md](docs/demo/test-output.md).

## Architecture

![As-built stack: Open-Meteo and USGS APIs feed fetch functions in the replay package, which land gzip files under data/raw and run PartitionJob in an Airflow 3.4.1 task; a PySpark 4.3 local job reads core over JDBC; PostgreSQL 17.12 holds the raw, stage, core, mart and ops schemas and the airflow database; dqkit runs SQL checks from DQ_CHECKS_PATH and obskit writes alerts to ops.alert and an optional webhook; GitHub Actions runs CI against a Postgres service](docs/figures/stack.png)

The as-built stack. Airflow runs one `PartitionJob` per day. Postgres holds both the warehouse and Airflow's metadata
database. Figure source: [stack.html](docs/figures/stack.html).

| Module | Lines | Owns |
|---|---|---|
| [`src/replay/jobs.py`](src/replay/jobs.py) | 402 | `PartitionJob` (lock, stage, audit, publish, hash, run_log) and the weather, quake and mart jobs |
| [`src/replay/raw.py`](src/replay/raw.py) | 73 | Content-addressed, write-once raw landing and `raw.landed_file` |
| [`src/replay/sources.py`](src/replay/sources.py) | 72 | The only API calls: `fetch_weather`, `fetch_quakes` with retry |
| [`src/replay/parse.py`](src/replay/parse.py) | 147 | Pure parsers that keep decimals as `Decimal` |
| [`src/replay/plan.py`](src/replay/plan.py) | 47 | The backfill planner: root range, then each downstream DAG |
| [`src/replay/spark_marts.py`](src/replay/spark_marts.py) | 93 | The Spark mart job over JDBC |
| [`src/replay/db.py`](src/replay/db.py), [`migrate.py`](src/replay/migrate.py), [`config.py`](src/replay/config.py) | 24, 48, 27 | Connection and sorted advisory locks, hash-checked migrations, settings |
| [`src/obskit/core.py`](src/obskit/core.py) | 153 | `Monitor` checks, Log, Table and Webhook sinks |
| [`src/dqkit/__init__.py`](src/dqkit/__init__.py) | 26 | Runs `dq/checks/<schema.table>/*.sql`; a returned row is a violation |
| [`dags/`](dags) | 50, 50, 38 | `weather_hourly`, `quake_events`, `daily_marts` |
| [`scripts/backfill.py`](scripts/backfill.py) | 172 | Backfill, rerun, replay, refetch, resume |

Line counts are `wc -l` at this commit.

## Data

| Source | What | Notes |
|---|---|---|
| [Open-Meteo archive API](https://open-meteo.com/) | Hourly `temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m` for 10 cities, model `era5`, UTC | One call per day for all 10 cities. The response array is mapped to cities by request order, `order by city_id` (R13) |
| [USGS FDSN event API](https://earthquake.usgs.gov/fdsnws/event/1/) | GeoJSON events, `minmagnitude=2.5` | One feature per event id. A revision keeps the id and raises `updated` |

Grain and keys, from [design.md](docs/design.md):

| Table | One row per | Key | History |
|---|---|---|---|
| `raw.landed_file` | landed file | `(source, ds, sha256)` | append-only |
| `core.weather_hourly` | city x UTC hour | `(city_id, ts_utc)` | restate the whole day |
| `core.quake_event` | USGS event, latest revision, including `deleted` tombstones (R20) | `event_id`, version `(updated_ms, row_sha256)` | latest wins; older revisions stay in raw |
| `mart.weather_daily` | city x UTC day | `(ds, city_id)` | restate the whole day |
| `mart.quake_daily` | UTC day with at least one event | `ds` | restate the whole day |
| `ops.run_log`, `ops.partition_hash` | DAG or table x ds x run x try | includes `try_number` | append-only |

The business day is the UTC day everywhere. Every measure is `numeric` at a fixed scale, so rounding happens once, in
Postgres. There is no personal data in either source.

Measured sizes on 2024-01-15 ([M1.md](ledger/handoffs/M1.md)): the Open-Meteo answer for 10 cities is 12,761 B (2,010 B
gzipped). The USGS answer with 66 events is 47,620 B (6,599 B gzipped). Over Q1 the quake volume was 6,328 events in 91
days, between 40 and 176 a day ([02-backfill.md](docs/evidence/M3.1/02-backfill.md)). That is below the design probe
of about 100 a day. After the M5 refetch `core.quake_event` holds 6,366 rows for Q1: 6,328 live events plus 38 deleted tombstones
([D7b](docs/evidence/M5/D7b-airflow-refetch.md), snapshot taken at 2024-01-01..2024-03-31).

## How it works, in figures

![One day through WeatherJob.run: land fetches the API and writes a content-addressed file with no lock; load holds a per-day advisory lock, stages, runs four audits, then publishes in one transaction with partition_hash and run_log; a failing audit writes an alert and leaves core unchanged](docs/figures/fig-1-wap.png)

Write-audit-publish. `land` is lock-free and idempotent. `load` stages, audits and publishes under one advisory lock. A
failing audit leaves `core` on its last published version.

![Three entrypoints, one code path: backfill calls the API in land, rerun finds the raw file in land, replay adopts from disk and never fetches; all three run PartitionJob.run with the same raw files in and the same partition_hash out](docs/figures/fig-2-three-entrypoints.png)

Three ways in. A backfill, a rerun and a replay differ only in what `land` does: fetch, find the file on disk, or adopt from disk with no fetch allowed. The `load` path is shared.

![Quake revisions in either order: revision A then B updates the core row; B then A makes A a no-op; both orders give the same core row and the same input digest over ops.applied_file](docs/figures/fig-3-quake-revisions.png)

Quake revisions. `MERGE` keeps the larger `(updated_ms, row_sha256)`, so an older revision after a newer one changes
nothing, and the input digest is taken over the files actually applied.

![The backfill planner: plan(weather_hourly, 2024-01-01, 2024-03-31) runs weather_hourly first, waits, then daily_marts over the same 91 days; quake_events is not in this plan](docs/figures/fig-4-planner.png)

The planner. Every edge is identity (day d to day d). `plan()` runs the root range, then each downstream DAG over the same
range, one `airflow backfill create` at a time.

![Determinism and recovery over the same 91 days: backfill, three weather and mart reruns and one quake rerun, one weather and mart replay, and two scheduler-kill drills leave all four snapshot hashes unchanged, one distinct hash per day on 91 of 91 days, and rerun_hash_mismatch 0; a separate panel shows the live run for 2026-12-10 failing the not_null audit](docs/figures/fig-5-determinism.png)

The result. Four snapshot hashes before and after, from the M3.1 evidence below.

## API ingestion: good practice, no silent loss, offline replay

![How an API response becomes a raw file in three modes: default fetches only if the day has no raw file, refetch always fetches and lands new bytes beside the old, replay adopts from disk and raises if a raw file is missing; fetch, body check and land file feed store.files, which the weather job reads as newest file only and the quake job merges as every file with newer wins](docs/figures/fig-6-land-path.png)

How `land` gets a file in each mode. `adopt` registers whatever is already on disk, so a lost ledger row is rebuilt from the files. Figure
source: [fig-6-land-path.html](docs/figures/fig-6-land-path.html).

M5 hardened the API side after a review that asked for good API practice, no discarded data, raw kept, backfill from stored data and a
check of what the API returns on each call. The audit and plan are in [docs/evidence/M5/](docs/evidence/M5/00-audit-plan.md); the rulings
R19 to R22 are in [governance.md](ledger/governance.md) and [design.md](docs/design.md). Test-first notes (RED, GREEN, mutation) are in
[docs/evidence/M5/tdd/](docs/evidence/M5/tdd/).

| Practice | Where in code | What proves it |
|---|---|---|
| Retries; `Retry-After` honoured | `retryable`, `wait`, `get` in [sources.py](src/replay/sources.py): 5 attempts, exponential backoff with jitter, `Retry-After` capped at 60 s, timeout 30 s (connect 10 s) | D2 ([D2-D5](docs/evidence/M5/D2-D5-fault-injection.md)): 503 then 200 gave 2 requests and 1 file; 429 with `Retry-After: 2` gave a 2.0 s gap, for both APIs. Unit tests in [test_sources.py](tests/unit/test_sources.py) |
| A 200 with a bad body lands nothing | `check` argument of `_land` in [jobs.py](src/replay/jobs.py), the same parser as `stage` | T1 (2 tests, RED then GREEN, mutant killed, [T1.md](docs/evidence/M5/tdd/T1.md)); D2: HTML, truncated and wrong-shape bodies gave 1 request, 0 files, 0 rows, for both APIs |
| Raw kept as the exact bytes, checked on every read | `land`, `adopt`, `read` in [raw.py](src/replay/raw.py): content-addressed, write-once, `RawIntegrityError` on an unreadable or mismatched file | D4 ([D4](docs/evidence/M5/D4-raw-sweep.md)): 186 of 186 registered files re-read by `RawStore.read`, 0 errors, 0 files off the ledger, 0 ledger rows without a file; a negative control caught its 3 injected faults. The sweep script is not committed, and it ran before the D7b refetch, so the 280 files now registered were not swept. T4 covers `adopt` |
| A rejected feature fails the day (R19) | `QuakeJob.stage` in [jobs.py](src/replay/jobs.py) raises when any feature fails parsing | T2 (RED, GREEN, mutant killed); D5: one bad feature of 132 gave a `failed` run_log row, one `run_failed` alert, and core unchanged (66 rows, same hash) |
| Deletions handled (R20); unverified live that a stored event gets a newer deleted revision, tested with a synthetic revision | `fetch_quakes` sends `includedeleted=true` ([sources.py](src/replay/sources.py)); [003_quake_deleted.sql](sql/migrations/003_quake_deleted.sql); the mart and `reconcile` count only non-deleted events | T8 (live check of the API shape first); D7b: 38 tombstones on 28 days, core +38 rows (6,328 live + 38 = 6,366), `mart.quake_daily` unchanged on all 91 days |
| `endtime` is inclusive | The `origin >= end` filter in `QuakeJob.stage` leaves an event at next midnight to the next day | T5 test (RED, GREEN, mutant killed); D6 ([D3-D6](docs/evidence/M5/D3-D6-api-facts.md)): an event at an exact second is found with that second as `starttime` or as `endtime`, so both ends are inclusive; fractional seconds in `endtime` are cut |
| Replay works offline and never fetches (R22) | The `replay` branch of `_land` in [jobs.py](src/replay/jobs.py); `--replay` in [backfill.py](scripts/backfill.py) | D1: network cut, 12 of 12 hashes equal, a missing raw file fails closed. D7a: 4 steps, `7 success, 0 failed` each, hashes and file count unchanged. T3 (RED, GREEN, mutant killed) |
| Refetch returns different bytes, same result | `--refetch` in `_land`; weather reads the newest file, quakes merge all files, newer revision wins | D3 and D7b (next paragraph); T6 tests; D7b: after 3 new Open-Meteo files, the weather and mart hashes of all 91 days are equal and `rerun_hash_mismatch` is 0 |

What the API returns differently on a rerun (live, 2026-12-12). Open-Meteo: two identical calls 3 s apart gave different sha256, and the
only differing JSON paths were `generationtime_ms` (10 of 10); the 1,200 hourly values matched, and the stored raw file for 2024-01-15
differed from live the same way (D3). So every weather refetch lands a new file, and the partition hash stays the same because the hash covers business
columns only (T6; D7b: 3 refetched days, all 91 days' weather and mart hashes equal). USGS: two calls 3 s apart were byte-identical,
including `metadata.generated`, so the R21 premise of a changing `metadata.generated` was not seen (D3, one pair of calls). The USGS
refetch over Q1 with `includedeleted=true` landed 91 files that all differ in bytes from the stored ones, but the 6,328 shared
features were property-identical and the only change was the 38 deleted events; one comparison cannot tell API drift from the new
parameter (D7b). Raw keeps both versions and nothing is overwritten (R21). The core quake hash moved on the 28 days that gained a tombstone
(63 of 91 days still have one hash; the second hash sits under a new input digest) and the mart hash did not, because the mart counts
live events only. `rerun_hash_mismatch` stayed 0.

## Spec targets and measured results

Environment: local Docker, PostgreSQL 17.12, Airflow 3.4.1, one machine. Targets are from
[design.md](docs/design.md) (SLOs) and [PLAN.md](PLAN.md). Measured values are from
[docs/evidence/M3.1/](docs/evidence/M3.1/) and [docs/evidence/M3.2/](docs/evidence/M3.2/oracle.md).

| Target | Measured | Verdict | Source |
|---|---|---|---|
| 91 of 91 days hashed in every pass, one hash per day, `rerun_hash_mismatch = 0`, over 1 backfill + 3 reruns + 1 replay | 91 of 91 days with one hash in all four tables; mismatch 0. `core.weather_hourly` and both marts: at least 5 passes each day (backfill + 3 reruns + replay; the design.md acceptance query covers `core.weather_hourly`). `core.quake_event`: at least 2 passes (backfill + 1 quake rerun; quakes were not replayed) | pass for weather and marts; quake ran fewer passes than the target | [06-final.md](docs/evidence/M3.1/06-final.md), [03-rerun.md](docs/evidence/M3.1/03-rerun.md) |
| Completeness: 91 of 91 days at 240 rows (21,840) | 91 days at 240, 21,840 rows | pass | [06-final.md](docs/evidence/M3.1/06-final.md) |
| Four tables unchanged by reruns and replay | The four snapshot hashes after the backfill equal those after 3 reruns, 1 quake rerun, 1 replay and 2 drills | pass (hash of business-column text) | [03-rerun.md](docs/evidence/M3.1/03-rerun.md), [04-replay.md](docs/evidence/M3.1/04-replay.md), [06-final.md](docs/evidence/M3.1/06-final.md) |
| Oracle agreement, 0 differing values | 144 of 144 hourly rows (576 of 576 cells), 6 of 6 mart rows (36 of 36 cells), 198 of 198 quake events (594 of 594 fields); 9 API requests, seed 20240331 | pass on a sample | [oracle.md](docs/evidence/M3.2/oracle.md) |
| Partitions published without passing the audit: 0 | An audit failure keeps the published day; an empty or all-null weather day fails the audit | pass by drill test, not by a count over history | [test_jobs.py](tests/integration/test_jobs.py), [test_drills.py](tests/integration/test_drills.py) |
| Full 91-day weather backfill under 30 min | 18 min 42 s for weather plus Spark marts. Reruns took 1,139 s, 1,119 s and 1,207 s, the replay 1,185 s. The quake backfill took 1 min 28 s | pass | [02-backfill.md](docs/evidence/M3.1/02-backfill.md), [03-rerun.md](docs/evidence/M3.1/03-rerun.md), [04-replay.md](docs/evidence/M3.1/04-replay.md) |
| `run_log` equation `rows_read = rows_written + rows_rejected + rows_collapsed` | 0 broken rows among 466 weather and 466 mart `published` rows | pass | [06-final.md](docs/evidence/M3.1/06-final.md) |
| Weather freshness | Not an SLO. Live days within the ERA5 lag fail `not_null` | as designed | [02-backfill.md](docs/evidence/M3.1/02-backfill.md) |

The definition of done in [PLAN.md](PLAN.md), item by item:

| # | PLAN result | Status |
|---|---|---|
| 1 | `docker compose up` starts Postgres 17, Airflow 3.4.1, PySpark | Met. `docker compose ps` shows 4 services up and healthy |
| 2 | Three DAGs on real data | Met |
| 3 | Q1 2024 backfill, completeness, oracle, 3 reruns, replay | Met, with the caveats above |
| 4 | Failure drills are automated tests | **Met.** 5 drills are automated. Airflow's own `--reprocess` selection has a test on the real metadata DB ([test_reprocess_selection.py](tests/dags/test_reprocess_selection.py), commit `07c9c13`, 3 cases, [T1](docs/evidence/M6/tdd/T1.md)) and a live drill ([drill D](docs/evidence/M6/drill-reprocess-failed.md)). Crash recovery stays partly manual (see Caveats) |
| 5 | `obskit` and `dq` used by every DAG; failures write `ops.alert` | Met. Tested in `tests/dags` and `tests/integration` |
| 6 | CI on GitHub | **Met.** First run green: `test` 35 s (ruff, 190 passed), `spark` 2m42s (5 + 15 passed) ([run](https://github.com/DhanushAnegondi/replay-engine/actions/runs/48937291234)) |
| 7 | README with stack diagram, figures, evidence, demo | This file |

Notes on the numbers:

- M5 moved some M3.1 numbers. `core.quake_event` for Q1 is now 6,366 rows (6,328 live + 38 deleted tombstones) with snapshot hash
  `301480e8...02cfb`, so the quake row in the "Four tables unchanged" line above describes the M3.1 state. The three other snapshot
  hashes (`core.weather_hourly` 21,840 rows, both marts) are equal after the M5 refetch and replays ([D7b](docs/evidence/M5/D7b-airflow-refetch.md)).
  `raw.landed_file` holds 280 files (184 usgs, 96 open_meteo), up from 186 (D7b).
- The 466 `published` rows per DAG are 91 x 5 passes, plus 1 `dags test` row and 10 chaos-drill rows
  ([06-final.md](docs/evidence/M3.1/06-final.md)).
- The quake input digest changes between passes, because it covers every applied USGS file and the live days add files.
  `ops.rerun_hash_mismatch` therefore compares only passes with the same digest for quakes. The per-day check
  `count(distinct hash) = 1` is the one that covers all digests, and it holds ([03-rerun.md](docs/evidence/M3.1/03-rerun.md)).

## Failure modes, and the test that proves each one

The design lists 14 failures ([design.md](docs/design.md), failure table). This table covers 12 of them and adds two cases the design does not list (empty quake day, replay). The other two have no row. "API error, 429 or timeout" is tested in [tests/unit/test_sources.py](tests/unit/test_sources.py) (`test_429_waits_at_least_retry_after_then_succeeds`, `test_5xx_and_timeouts_are_retried_with_growing_backoff`, `test_gives_up_after_five_attempts_with_the_last_status`). "Two quake loads around midnight" has no end-to-end test. Only its parts are tested: the quake job takes the global `(2, 0)` lock (`test_lock_keys_per_dag`, [tests/unit/test_jobs.py](tests/unit/test_jobs.py)), and a second session cannot take a held `(2, 0)` (`test_second_session_blocks_on_held_key`, [tests/unit/test_db.py](tests/unit/test_db.py)).

| Failure | What must hold | Test |
|---|---|---|
| Duplicate run of one day | Same rows, one hash after 3 reruns | `test_weather_rerun_three_times_gives_one_hash_and_the_same_rows` ([test_jobs.py:82](tests/integration/test_jobs.py)); the M3.1 reruns on 91 days |
| Crash in `land` after the rename | The next `land` registers the file instead of fetching | `test_a_retry_registers_a_file_written_before_the_crash` ([test_raw.py:27](tests/integration/test_raw.py)), `test_landing_adopts_an_unregistered_file_instead_of_fetching` ([test_jobs.py:202](tests/integration/test_jobs.py)) |
| Crash in `load` before commit | The published day stays; a rerun matches its hash | `test_a_load_that_dies_before_commit_leaves_the_published_day_and_a_rerun_matches_it` ([test_drills.py:108](tests/integration/test_drills.py)) |
| Crash after publish, before task success | The retry republishes the same hash | No dedicated test. Covered only by the rerun test above |
| Empty or all-null weather day | The audit fails, an alert is written, the published day stays | `test_an_empty_weather_day_fails_the_audit_alerts_and_keeps_the_published_day` ([test_drills.py:173](tests/integration/test_drills.py)); live: 2026-12-10, `not_null = 240` ([02-backfill.md](docs/evidence/M3.1/02-backfill.md)) |
| Empty quake day | It publishes and only raises a volume alert | `test_an_empty_quake_day_publishes_and_only_raises_a_volume_alert` ([test_jobs.py:469](tests/integration/test_jobs.py)) |
| Volume monitor errors after a quake publish | The run stays `published`; the error is logged, not raised | `test_a_monitor_error_after_publish_is_logged_and_the_published_run_stands` ([test_jobs.py](tests/integration/test_jobs.py)) |
| Corrupt raw file | Through `land`, `adopt` raises `RawIntegrityError` and the land task fails (Airflow task alert only). When `WeatherJob.run` reads the bad file directly, as this test does, the run is logged `failed`, alerted and re-raised | `test_a_corrupt_raw_file_logs_a_failed_run_alerts_and_reraises` ([test_jobs.py:120](tests/integration/test_jobs.py)) |
| Audit failure | `core` stays; alert and `audit_failed` run_log row | `test_audit_failure_keeps_the_published_day_alerts_and_logs` ([test_jobs.py:96](tests/integration/test_jobs.py)) |
| Revised quake event | The newer revision wins in either order; touched days are rehashed | `test_quake_newer_revision_wins_in_any_order_and_touched_days_are_rehashed` ([test_jobs.py:324](tests/integration/test_jobs.py)) |
| Older revision replayed | `MERGE` is a no-op; no hash mismatch | `test_newer_then_older_revision_and_reruns_log_no_hash_mismatch` ([test_jobs.py:340](tests/integration/test_jobs.py)), `test_older_day_loaded_first_then_reruns_log_no_hash_mismatch` ([test_jobs.py:348](tests/integration/test_jobs.py)) |
| Two writers on one day | The second waits for the lock, then rewrites identically | `test_a_second_writer_of_the_same_day_waits_on_the_lock` ([test_jobs.py:359](tests/integration/test_jobs.py)). It does not prove that stage and audit are inside the lock ([governance.md](ledger/governance.md), LATER) |
| Backfill killed mid-range | Only unfinished days run again | `test_rerunning_only_the_unfinished_day_leaves_the_finished_day_untouched` ([test_drills.py:139](tests/integration/test_drills.py)) works at the job level: a killed load leaves no partial day, and rerunning one day leaves the other untouched. The test picks the unfinished day itself. Airflow's selection of failed days (`backfill.py --reprocess failed`, passed on as `--reprocess-behavior failed`) is tested in `test_airflow_private_do_dry_run_selects_dates_per_reprocess_behavior` ([test_reprocess_selection.py](tests/dags/test_reprocess_selection.py)) and drilled in [drill D](docs/evidence/M6/drill-reprocess-failed.md). Manual drills A and B ([05-chaos.md](docs/evidence/M3.1/05-chaos.md)) show the restarted scheduler resuming by itself |
| Replay builds the same hash from raw only | Same hash, no new raw file | `test_replay_reads_only_landed_files_and_rebuilds_the_same_hash` ([test_jobs.py:131](tests/integration/test_jobs.py)); M3.1 replay on 91 days |
| Mart before its inputs | The task fails and retries | `test_marts_publish_both_tables_from_the_locked_core_day` ([test_jobs.py:478](tests/integration/test_jobs.py)) covers the publish, and also checks that a mart run before both inputs are published raises `not published` and logs a `failed` run ([test_jobs.py:498](tests/integration/test_jobs.py)). The upstream gate in `backfill.py` keeps its day logic in `missing_upstream`, which is unit-tested in [test_plan.py](tests/unit/test_plan.py) (`test_marts_gate_names_each_upstream_and_its_unpublished_days`, `test_marts_gate_passes_when_every_upstream_day_is_published`, `test_single_upstream_or_root_dags_are_not_gated`). The `upstream_gaps` wrapper in `backfill.py`, which reads `ops.run_log`, has no automated test. It was run by hand: read-only against the live stack, a 2023-12-30 start was refused with "quake_events not published on 2023-12-30..2023-12-31" ([M2.md](ledger/handoffs/M2.md)), and the 3-day smoke passed through it ([07-fixed-backfill-smoke.md](docs/evidence/M3.1/07-fixed-backfill-smoke.md)) |

The manual scheduler-kill drills ([05-chaos.md](docs/evidence/M3.1/05-chaos.md)):

| Drill | What was killed | Result |
|---|---|---|
| A, weather slice 2024-02-01..10 | `airflow-scheduler`, once 4 new weather days were published | Every day still had 240 weather rows and its prior hash; no `load` was in flight. After `docker compose up -d --wait` the scheduler resumed the backfill by itself and published the other 6 days (all 10 run_log rows since the start are try 6, 4 of them from before the kill). A `--reprocess failed` run during that resume was refused (`AlreadyRunningBackfill`, exit 3 at the time; since `9cb774d` the script waits for the running backfill, L-010). Run again after the old backfill completed, it took 26 s, printed 10 success and loaded nothing |
| B, marts slice 2024-02-01..10 | `airflow-scheduler`, with a Spark `load` running | `ops.run_log` had no new row at the kill and every day was at its prior hash. The restarted scheduler retried the two killed loads as try 7 and published them. `--reprocess failed` found nothing left |

A killed try writes nothing to `ops.run_log` or `ops.alert`. Airflow's `task_instance` history is the only record of it.

## Why the results can be trusted

- **One independent oracle.** Neon (`gemini-4-neon`) wrote its own stdlib script with no import from `src/`, picked a
  seeded sample, and compared the warehouse to live API answers ([oracle.py](docs/evidence/M3.2/oracle.py),
  [oracle.md](docs/evidence/M3.2/oracle.md)).
- **The hash reacts to change.** A 0.1 change on one temperature moved the snapshot hash, so an unchanged hash rules out a
  changed row ([03-rerun.md](docs/evidence/M3.1/03-rerun.md)).
- **Two review vendors, and they found different bugs.** The M0.2 design review used Sol and Neon. Sol found the concurrent
  `MERGE` and null version sort; Neon found that `@daily` is point-in-time in Airflow 3 ([L-003](ledger/lessons.md),
  [review-m0.2.md](docs/review-m0.2.md)). The design changed 15 times after one round (R1 to R15).
- **Reviews were skipped, then caught.** The governor sent back 8 milestone handoffs. The commonest reason was that the PLAN
  reviewer never ran. The lead then dispatched them all, and each ruling is filed ([governance.md](ledger/governance.md),
  [L-011](ledger/lessons.md)).
- **Mutation checks, per unit.** Examples: dropping the newer-wins guard failed 3 tests, `landed_at` ascending failed the
  refetch test, and the drill suite killed 3 mutants (publish outside the transaction, unlock removed, audit guard
  disabled) ([M2.md](ledger/handoffs/M2.md)). They were run on selected suites, not on all of them.
- **RED before GREEN is not always on file.** The governor ruled that M1.2 staged its RED run after the code existed (a finished core.py moved aside), and that M1.3 and M2.2 have no RED test run in the trace at all (M2.2 wrote its test after the code). The lead waived all three, citing a mutation that already failed each suite, and wrote the rule going forward: a RED run in the trace before code ([governance.md](ledger/governance.md)).
- **The agents were audited from a trace.** A hook (`.claude/hooks/trace.py`) logged each Claude Code tool call to `ledger/trace.jsonl`. That file is git-ignored and not in a clone. Each tool-call row holds the tool name, a short input (Bash commands cut to 240 characters) and an `ok` flag; a failed call also keeps the first 240 characters of its error text, and a successful call keeps no output. Subagent start and stop rows carry no tool, input or flag. The tracer wrote the run table from it ([agent-runs.md](ledger/agent-runs.md)). A row with `ok: true` only means the tool returned, so a failure hidden behind it cannot be ruled out from the trace ([L-005](ledger/lessons.md)). The governor checked results by re-running commands ([governance.md](ledger/governance.md)). The Sol and Neon reviews ran outside Claude Code: the trace holds the lead's `delegate_task` call that dispatched each one, but not the reviewers' own tool calls.
- **Evidence is piped from the command.** Each capture in `docs/evidence/M3.1/` names its command, start time and exit
  code. The governor re-ran `snapshot.sql` and `checks.sql` and found the numbers equal ([governance.md](ledger/governance.md)).

## Design, with numbers

Design doc: [docs/design.md](docs/design.md). Rulings: [docs/review-m0.2.md](docs/review-m0.2.md). DDL:
[sql/migrations/](sql/migrations/).

| Choice | Evidence | Source |
|---|---|---|
| Publish a day by delete and insert in one transaction, not a partition per day | 240 deletes and 240 inserts per publish. The partition arm needs 1,095 partitions over 3 years and DDL locks on the parent. The reverse trigger is a day over about 1M rows or a publish over 5 s | [design.md](docs/design.md), write paths |
| `land` and `load` are separate tasks | `land` is lock-free and idempotent; `load` holds one connection and an advisory lock from first read to last write. A killed worker drops the lock with the connection | [design.md](docs/design.md), R1 |
| Content-addressed raw files `<ds>.<sha8>.json.gz`, never renamed | gzip with `mtime=0`, tmp file then `os.replace`, then register. A crash between rename and insert is repaired by the next `land` | [design.md](docs/design.md), R6 |
| The only clock is `data_interval_start` | All three DAGs use `CronDataIntervalTimetable("0 0 * * *", timezone="UTC")`. In Airflow 3.4.1 `@daily` is point-in-time by default | [design.md](docs/design.md), R2 |
| Hashes use explicit formatting, `collate "C"` and no `t::text` | Identical hashes under `DateStyle` `SQL, DMY` and `ISO, YMD`, proven on Postgres 17 | [design.md](docs/design.md), determinism rule 6 |
| Quake input digest over applied files, not landed files (R17) | See the postmortem | [design.md](docs/design.md), R17; [runbook.md](docs/runbook.md); commit `464e3c1`; [jobs.py](src/replay/jobs.py) |
| Per-day atomicity, not all-or-nothing for a whole backfill | Mid-backfill a reader can see some days restated and others not. Lifts when a consumer reads a range and must not see mixed logic | [design.md](docs/design.md), R15 |
| Volume is monitor-only | A zero-event quake day publishes; `obskit` alerts but never blocks | [design.md](docs/design.md), R12 |
| Marts take three locks: `(1, day)`, `(2, 0)`, `(3, day)`, in sorted key order | `advisory_locks` sorts the keys before taking them ([db.py](src/replay/db.py)), so two writers cannot deadlock. The locks table in design.md lists them as `(3, day)`, `(1, day)`, `(2, 0)`, but the sort sets the real order | [design.md](docs/design.md), locks table; [interfaces.md](docs/interfaces.md); [db.py](src/replay/db.py) |
| Spark in local mode inside the Airflow image | About 20 s per `daily_marts` `load` task, each one a cold local Spark session (Airflow `task_instance` for `daily_marts` `load` on backfill runs: 482 task instances across M3.1, the M3.1b smoke and the demo, 2 of them failed; mean 19.7 s, successful 10.4-24.8 s, [08-mart-task-durations.md](docs/evidence/M3.1/08-mart-task-durations.md)). The M2.2 note of about 9.5 s a day ([STATE.md](ledger/STATE.md), [M2.md](ledger/handoffs/M2.md)) has no command output behind it and was not borne out. JDBC needs `.option("driver", "org.postgresql.Driver")` ([L-002](ledger/lessons.md)) | [08-mart-task-durations.md](docs/evidence/M3.1/08-mart-task-durations.md) |

Scale, estimated before the build ([design.md](docs/design.md)): 240 weather rows a day, 21,840 for 91 days, about 2 MB.
The estimate for the Spark backfill was about 15 min for 91 days; the measured weather plus marts backfill was 18 min 42 s.

## Operations

The DAGs start paused. `scripts/backfill.py` unpauses each DAG it backfills, because a queued backfill run moves to running only while the DAG is unpaused (Airflow 3.4.1 `dagrun.py`, `is_paused` check). Since M6 (commit `b76bbc7`) it pauses the DAG again when the step ends, if it found the DAG paused ([runbook](docs/runbook.md), L-008). On a timeout (exit 2) the DAG stays unpaused, because runs are still active; an exit 3 (any failed Airflow CLI call) also skips the re-pause, and runs may be active if the backfill was already created. Pause it by hand then (`docker compose exec -T airflow-scheduler airflow dags pause <dag>`). The one live run the scheduler may create at unpause still fails the `not_null` audit while ERA5's lag stands.

What Airflow selects per `--reprocess` value, for dates already in the range ([T1](docs/evidence/M6/tdd/T1.md), checked by [test_reprocess_selection.py](tests/dags/test_reprocess_selection.py)):

| `--reprocess` | Dates Airflow creates a run for |
|---|---|
| `none` | Dates with no run |
| `failed` | Dates with no run, and dates whose run failed. A failed scheduled or manual run is cleared and rewritten as a backfill run |
| `completed` | Dates with no run, and dates whose run failed or succeeded |

A running or queued run is never recreated under any value. The script then waits and exits 2 at the timeout. The test seeds 7 runs of mixed type and state plus one empty date. From the Airflow 3.4.1 source and not covered by the test: only the latest run per date counts, and a cleared run takes run type backfill. Drill D marked one of 3 successful days failed. `--reprocess failed` recreated that day and left the other two untouched, and the DAG ended paused. Alerts go to `ops.alert`
and, if `ALERT_WEBHOOK_URL` is set, to a webhook. The webhook URL is never logged ([governance.md](ledger/governance.md)).

| Task | Command |
|---|---|
| Start the stack | `make up` (creates `.env` from `.env.example`, builds the image, waits for health) |
| Backfill a range, lineage order | `uv run python scripts/backfill.py --dag quake_events --from 2024-01-01 --to 2024-03-31 --no-downstream`, then `--dag weather_hourly` (it also runs `daily_marts`) |
| Rerun the same days | `... --dag weather_hourly --from D1 --to D2 --reprocess completed` |
| Replay from raw only | `... --replay --reprocess completed` |
| Recover a day landed before the source was complete | `... --refetch` (implies `--reprocess completed`; an explicit `--reprocess failed` lists 0 runs on a range Airflow already backfilled, D7b; `--refetch` with `--replay` is refused) |
| Resume after a crash | `docker compose up -d --wait`, then `... --reprocess failed` |
| Stop | `make down` |

### Exit codes of `scripts/backfill.py`

| Code | Meaning |
|---|---|
| 0 | Every step finished with all days `success` |
| 1 | A day failed, or an upstream DAG has no `published` row for a day in the range. The message names the DAG and days |
| 2 | Timed out (default 120 min), another backfill still active at the timeout, or bad arguments such as `--refetch` with `--replay` |
| 3 | An Airflow CLI call failed. Example: the scheduler is down, so `list-runs` cannot run |

Source: [backfill.py](scripts/backfill.py), [runbook](docs/runbook.md).

### Runbook

Full text: [docs/runbook.md](docs/runbook.md). Checks after every action, with `psql` meaning
`docker compose exec -T postgres psql -U warehouse -d warehouse`:

```bash
psql < docs/evidence/M3.1/checks.sql     # rerun_hash_mismatch = 0, one hash per table x ds, run_log equation
psql < docs/evidence/M3.1/snapshot.sql   # rows and snapshot hash per table over 2024-01-01..2024-03-31
```

- Save the snapshot before any rewrite. After a rerun or replay the four hashes must not change.
- Run migrations only through the compose `warehouse-migrate` service, never by hand ([L-007](ledger/lessons.md)).
- Do not keep `airflow dags test X D` runs in a range you will backfill. A manual run occupies its logical date, so the
  backfill skips that day. `dags test X D` loads ds D minus 1 ([L-006](ledger/lessons.md), [L-009](ledger/lessons.md)).
- After a scheduler kill, `backfill create` is refused with `AlreadyRunningBackfill` while Airflow resumes the old one
  ([L-010](ledger/lessons.md)). `backfill.py` waits for it, retrying every 15 s.
- A weather day that audits `not_null` is not a crash. Wait for ERA5, then refetch.
- One backfill at a time. Memory is the limit.

### Data-quality checks

Audits run on the stage table inside the lock, before publish. Each is a SQL file under `dq/checks/` that returns the
violating rows. Zero rows is a pass.

| Table | Check | Fails when |
|---|---|---|
| `stage.weather_hourly` | `completeness` | A day has other than 240 rows, or a city lacks 24 distinct hours; expected rows follow the `core.city` count |
| `stage.weather_hourly` | `key_unique` | `(city_id, ts_utc)` appears twice |
| `stage.weather_hourly` | `not_null` | Any measure is null (archive not ready, or schema drift) |
| `stage.weather_hourly` | `range` | Temperature outside [-90, 60], precipitation or wind below 0, humidity outside [0, 100] |
| `stage.quake_event` | `in_window` | Origin outside `[ds, ds+1)` |
| `stage.quake_event` | `valid_row` | A required field is null, magnitude outside [-2, 10], status not `automatic` or `reviewed`, or latitude or longitude out of range |
| `stage.weather_daily` | `reconcile` | Mart rows differ from locked core (symmetric difference, recomputed from core) |
| `stage.quake_daily` | `reconcile` | Mart row differs from locked core in `events`, `reviewed_events` or `max_magnitude` (symmetric difference, recomputed from core), including a missing mart row for a day with events or a mart row for a day with no events |

Source: [design.md](docs/design.md) (WAP audits), [dq/checks/](dq/checks/), [governance.md](ledger/governance.md) (reconcile
rewrite, b5074ec).

## Postmortem: the quake digest named files the load had not applied (R16, R17)

The builder caught this in the first `jobs.py` commit (`0868f14`): a strict xfail test named the R16 gap and asked the lead to rule, and R17 (`464e3c1`) is the fix. This was before any real run, so no published table was wrong.
Sources: [design.md](docs/design.md) (R16), [M2.md](ledger/handoffs/M2.md), [governance.md](ledger/governance.md), commit
`464e3c1`.

**What we assumed.** After the M0.2 review, the lead ruled (R16) that a quake partition depends on every landed quake
file, because loads take a global lock and rehash the days they touch. So `ops.partition_hash.input_sha256` for quakes was
the sha256 of the sorted shas of all landed USGS files. A replay of the same file set would then never log a mismatch.

**What happened.** R16 was written into the design after the review round and was never re-reviewed
([governance.md](ledger/governance.md), M0.2 row). The first `jobs.py` (commit `0868f14`, 2026-12-11 22:53) implemented it, and its own tests already recorded the gap: `test_older_revision_loaded_first_logs_no_hash_mismatch` was a strict xfail with the reason "R16 gap: the quake input digest covers landed files, not applied ones, so loading the older day first logs its pre-move hash under the same digest as the later rehash; lead to rule". `test_newer_then_older_revision_and_reruns_log_no_hash_mismatch` was in the same commit and passed. In the R17 round (commit `464e3c1`) the same builder removed the xfail, renamed that test to `test_older_day_loaded_first_then_reruns_log_no_hash_mismatch` with added reruns, and added a corrupt-file test. 4 tests failed against the R16 code, among them the older-day-first mismatch (M2.md, "R17 round 4 failed (older-day-first mismatch, corrupt-file failed-run)"). The mechanism below is stated in that xfail reason and in the fix's commit message.

**Likely impact if it had shipped (reasoned, not observed).** A true replay could look like a nondeterminism bug, or a
real change could hide behind a digest that did not change. The one metric the project exists to show,
`rerun_hash_mismatch = 0`, would not have been reliable for quakes.

**Root cause.** The digest covered what was landed, but the hash describes what was applied. In the commit message's words,
the logged digest is now taken from the applied set "so loading days in any order logs one hash per input". A ruling added
after the review was never re-reviewed; only the builder's strict xfail test checked it against a second order of loads, before any real run.

**Fix.** Commit `464e3c1`, 2026-12-11 22:55, two minutes after the first version. It adds `ops.applied_file`
([002_applied_file.sql](sql/migrations/002_applied_file.sql), 5 lines). Each USGS file a quake publish merges is recorded,
and the logged digest is taken after the merge from that set, so loading days in any order logs one hash per input
(commit message). The same commit makes any non-audit exception write a `failed` run_log row and one alert.

**Test.** The two order tests above, and `test_a_corrupt_raw_file_logs_a_failed_run_alerts_and_reraises`. The builder's
mutation checks that removed the newer-wins guard failed 3 tests ([M2.md](ledger/handoffs/M2.md)).

**What it still costs.** The digest now moves between passes, because the live days add applied files. In M3.1 `core.quake_event` showed up to 3 input digests per day (`mart.quake_daily` showed 1), and `ops.rerun_hash_mismatch` compares only equal digests
([03-rerun.md](docs/evidence/M3.1/03-rerun.md)). The check that covers all digests is one distinct hash per day. A replay
into an emptied core must also truncate `ops.applied_file` ([runbook](docs/runbook.md)).

**Lesson.** A ruling made after a review needs the same review. Test the order of loads, not only repeats of one load.

**Also found, M3.1.** The `airflow dags test` runs left in Airflow blocked ds 2024-01-16 from the backfill, because they sat
at logical date 2024-01-16 for ds 2024-01-15 ([01-baseline.md](docs/evidence/M3.1/01-baseline.md), [L-006](ledger/lessons.md),
[L-009](ledger/lessons.md)). The three runs were deleted from Airflow metadata only. The warehouse rows stayed, and the
backfill republished the day.

## Limits

- **Per-day atomicity only.** A reader can see some days restated and others not during a backfill (R15).
- **Late quake revisions are not picked up automatically.** A revision after the day needs an explicit `--refetch`
  ([design.md](docs/design.md), not built).
- **USGS deletions are applied as tombstones, but only when a day is fetched again.** A deletion after the day was landed is expected to show up on the next `--refetch` ([R20](docs/design.md)); the Q1 refetch found 38 tombstones, all for ids not in core before. No stored event was seen flipping to deleted live: that path is tested only with a synthetic revision (T8, D7b).
- **Weather is not fresh.** Open-Meteo publishes ERA5 "daily with 5 days delay" ([Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)), so a live run for a day still inside that delay lands nulls and fails the `not_null` audit until the day is refetched ([design.md](docs/design.md), [runbook](docs/runbook.md)).
- **A killed try leaves no `run_log` row.** Only Airflow's task history shows it.
- **`unpause` can start one live run.** See the known issues.
- **Local only.** One laptop, local Spark, no production load. The scale estimates for 10x cities are estimates.
- **Open-Meteo's free tier** is for non-commercial use and limited to 10,000 calls a day ([pricing](https://open-meteo.com/en/pricing)).
  A full backfill into an empty raw store makes one weather request a day, 91 in all, plus any retries (not counted); Open-Meteo may count a 10-location request as more than one call, which
  this project did not measure.

### Not built

| Item | Status |
|---|---|
| All-or-nothing publish of a whole backfill (the spec's Iceberg branch fast-forward) | Agreed scope cut, R15 |
| Persisted plan store with a content hash | Airflow's backfill and run records plus `ops` are the plan state |
| Interval mappers for rollups and rolling windows | No such table exists |
| Watermarks and automatic restatement of late data | Explicit `--refetch` instead |
| Partition leases, Airflow pools, priority weights | Advisory locks and `max_active_runs` are enough on one laptop |
| Table partitioning, batched Spark jobs, SCD2 for quakes, roles per layer, OpenLineage | Cost more code than a load this size needs |
| Iceberg, dbt, Kafka, Kubernetes, Terraform, Celery, Great Expectations, Soda | Non-goals in [PLAN.md](PLAN.md) |

## Run it

Prerequisites: Docker with Compose v2 (`docker compose`), GNU make and [uv](https://docs.astral.sh/uv/). uv uses an installed Python 3.12 or newer (`requires-python = ">=3.12"`) or downloads one if none is found.

```bash
cd replay-engine
make up                               # copies .env.example to .env on first run, builds, waits for health
uv run python scripts/backfill.py --dag quake_events   --from 2024-01-01 --to 2024-03-31 --no-downstream   # 1 min 28 s measured
uv run python scripts/backfill.py --dag weather_hourly --from 2024-01-01 --to 2024-03-31                   # 18 min 42 s measured, with marts
bash scripts/demo.sh                  # rerun, replay, hashes; pauses all DAGs at the end
make down
```

The Airflow UI is at `http://127.0.0.1:8080`. The user and password are `_AIRFLOW_WWW_USER_USERNAME` and
`_AIRFLOW_WWW_USER_PASSWORD` in `.env`. Postgres listens on `127.0.0.1:5433`. Open-Meteo and USGS need no key. The data
under `data/` and the Postgres volume are not in git, so a fresh clone must run the two backfills before the demo.

## Tests and checks

| Command | Runs | Result at this revision |
|---|---|---|
| `uv run pytest tests/unit -q` | Planner, backfill script, hashes, parsers, raw, sources, obskit | 94 passed in 0.78 s |
| `make test-int` | Integration tests against a test database on the compose Postgres: jobs, drills, dq, raw, migrate, schema, obskit | 100 passed in 8.52 s |
| `make test-dags` | DAG integrity: imports, schedule, retries, alert callback, `land` and `load` rules, replay param wiring, fail-fast `land`, Airflow reprocess selection | 26 passed in 2.85 s |
| `make test-spark` | The Spark mart job, in the Airflow container | 5 passed in 21.75 s |
| `make check` | `ruff check` and the unit tests | All checks passed; 94 passed |

Total: 225 tests (94 + 100 + 26 + 5), run at `4b176a1`. Real output: [docs/demo/test-output.md](docs/demo/test-output.md). CI ([ci.yml](.github/workflows/ci.yml))
runs the same four suites (`tests/dags` since commit `a149df3`) with actions pinned to commit SHAs. First GitHub run: green ([48937291234](https://github.com/DhanushAnegondi/replay-engine/actions/runs/48937291234)).

## How it was built

Claude Code agents built it, one milestone at a time, each with a named owner agent, a skill list, a model and a reviewer
([PLAN.md](PLAN.md)). A governor agent audited the M0.2 to M3.1 handoffs against that table in two gates (M0, and M1 to M3.1). The final governor gate (Fable) audited everything after that, including M3.2, M4 and the review-fix commits, and ruled ACCEPT WITH CONDITIONS: one green CI run on GitHub (met: [run 48937291234](https://github.com/DhanushAnegondi/replay-engine/actions/runs/48937291234)), and an automated test of Airflow's own `--reprocess failed` selection (met in M6: [test](tests/dags/test_reprocess_selection.py), commit `07c9c13`) ([governance.md](ledger/governance.md), Final gate and PLAN result 4). Every Sol and Neon review is filed verbatim in [ledger/reviews/](ledger/reviews/). A tracer agent kept the run table to the end, workflow agents included ([agent-runs.md](ledger/agent-runs.md)). Recorded deviations include M1.1b on Opus, not Sonnet; the waived retroactive RED runs for M1.2, M1.3 and M2.2; and the M2.3 fold, which was not accepted, after which pipeline-tester added the missing crash-resume and empty-weather-day drills (`b3bce38`) ([governance.md](ledger/governance.md)). The
project memory is in [ledger/](ledger/): [STATE](ledger/STATE.md), [governance](ledger/governance.md),
[lessons](ledger/lessons.md) (L-001 to L-023), [agent runs](ledger/agent-runs.md) and [handoffs](ledger/handoffs/).

| Milestone | Commits | What landed |
|---|---|---|
| M0 design and runtime | `53cd36f`, `7a86bf8`, `0adecd1` | Design R1 to R15 from review plus the lead's R16, compose stack, migrations as a deploy step |
| M1 core | `3ce56e3`, `ec9e01c`, `33c4498`, `23d90c2`, `0868f14`, `464e3c1` | db and locks, obskit, dqkit, raw landing, the WAP job, R17 |
| M2 DAGs, Spark, CI | `aa61096`, `0969256`, `12749af` | Spark marts, CI workflow, three DAGs and the planner |
| M3.1 backfill and proof | `6385e8a` to `e08a687` | Q1 backfill, 3 reruns, replay, chaos drills |
| M3.2 oracle | `900bfa0` | Independent reconciliation, PASS |
| M4.1 figures | `9f33983`, `a1134af`, `63217ab` | Stack diagram and five figures, then the design-review fixes |
| M5 API hardening | `6744131` to `503ca5b` | Audit, R19 to R22, body check, replay without fetch, tombstones, drills D1 to D7b, figure 6 |
| Review fixes | `b6ffcb0`, `0f37108`, `b3bce38`, `b5074ec`, `9cb774d`, `37bc45b` | Code and data review findings, R18 refetch, drill tests, dq reconcile, backfill gate, 3-day smoke |

## Credits

- Weather data: [Open-Meteo](https://open-meteo.com/), licensed [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) ([licence](https://open-meteo.com/en/licence)), attribution "Weather data by Open-Meteo.com". The data was fetched through the free API, which Open-Meteo's [terms](https://open-meteo.com/en/terms) limit to non-commercial use; that is a rule of the API tier, not of the data licence. ERA5 reanalysis (`models=era5`) is from the Copernicus Climate Change Service under the Copernicus Licence: "Generated using Copernicus Climate Change Service information 2022" (as shown on the [Open-Meteo historical weather API page](https://open-meteo.com/en/docs/historical-weather-api)).
- Earthquake data: [USGS](https://earthquake.usgs.gov/) FDSN event web service (US government work, public domain).
- Logos in the stack diagram: the Open-Meteo favicon, the USGS logo from Wikimedia Commons, and the others from
  [svgl](https://svgl.app/) or the project's official brand pages.
- Figure style: the agent-harness article by Maarten Grootendorst, replicated in
  [docs/style/](docs/style/) and drawn with the `stack-diagram` and `diagram-design` skills.
- Installed skills, agents and their sources: [.claude/SOURCES.md](.claude/SOURCES.md).

## Repository layout

| Path | What it holds |
|---|---|
| `src/replay/` | Pipeline core: jobs, raw landing, sources, parsers, planner, Spark marts, db, migrations |
| `src/obskit/`, `src/dqkit/` | Observability library, data-quality runner |
| `dq/checks/` | The 8 audit SQL files, one folder per stage table |
| `dags/` | `weather_hourly`, `quake_events`, `daily_marts` |
| `sql/migrations/` | `001_init.sql` (schemas, tables, hash functions, views), `002_applied_file.sql`, `003_quake_deleted.sql` |
| `scripts/` | `backfill.py` (planner CLI), `demo.sh` (this README's demo) |
| `tests/` | `unit/`, `integration/`, `dags/`, `spark/`, fixtures |
| `docs/design.md`, `docs/runbook.md`, `docs/interfaces.md`, `docs/review-m0.2.md` | Design, operations, module interfaces, review rulings |
| `docs/evidence/` | M3.1 backfill, rerun, replay, chaos captures with `snapshot.sql` and `checks.sql`; M3.2 oracle; M5 audit, TDD notes and drills D1 to D7b |
| `docs/figures/` | The stack diagram and six figures, with HTML sources |
| `docs/demo/`, `docs/img/` | Demo transcript, test output, whiteboard page, number trace; Airflow UI screenshots |
| `ledger/` | State, governance rulings, lessons, agent runs, handoffs (the tool-call trace `ledger/trace.jsonl` is git-ignored and stays local) |
| `.github/workflows/` | CI |
