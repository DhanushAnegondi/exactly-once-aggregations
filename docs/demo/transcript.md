# Demo transcript

Command, from the repository root on the running stack (job, ingest, serve and watch up):

```bash
bash scripts/demo.sh 2>&1 | tee
```

| Field | Value |
|---|---|
| Revision | `41d7f8d` (scripts/demo.sh uncommitted at run time; committed unchanged with this file) |
| Start (UTC) | 2026-12-12T21:31:41Z |
| End (UTC) | 2026-12-12T21:42:19Z |
| Total run time | 10 min 38 s |
| Exit code | 0 |
| Wait inside the run | Step 4 waited from 21:32:16 to 21:42:00 (watermark times) for 20 minutes of final history: the live job 8c6aad1f was started at 21:21:47 after the M3.1 drills, and the first served minute is 21:21. On a stack with that history the step does not wait |
| Environment | local Docker: apache/kafka:4.4.0, Flink 2.3.1 (one TaskManager), postgres:17.12; live Coinbase feed |

Full output, unedited:

```text
== 1. Flink job state and checkpoints (REST http://localhost:8081)
job 8c6aad1fdfabbab53d5a65f92c1e09e2 RUNNING, checkpoints completed=20 failed=1, last id=20 duration=88 ms
== 2. newest minute in serve.agg_1m and its hour in serve.agg_1h
 product_id |      window_start      | trade_count |    volume    | open_price | close_price 
------------+------------------------+-------------+--------------+------------+-------------
 BTC-USD    | 2026-12-12 21:30:00+00 |        1311 |   3.82159753 |   47919.99 |    47924.46
 DOGE-USD   | 2026-12-12 21:30:00+00 |          18 |     321517.9 |    0.04765 |     0.04769
 ETH-USD    | 2026-12-12 21:30:00+00 |         124 |  62.23574018 |     1464.4 |     1465.26
 LTC-USD    | 2026-12-12 21:30:00+00 |          48 | 100.22660277 |      39.83 |      39.867
 SOL-USD    | 2026-12-12 21:30:00+00 |         152 | 920.18068913 |      57.53 |       57.56
 XRP-USD    | 2026-12-12 21:30:00+00 |          91 | 42003.873738 |     0.7812 |      0.7819
(6 rows)

 product_id |       hour_start       | trade_count |    volume     | open_price | close_price 
------------+------------------------+-------------+---------------+------------+-------------
 BTC-USD    | 2026-12-12 21:00:00+00 |        5477 |   20.10443814 |   47856.55 |    47924.46
 DOGE-USD   | 2026-12-12 21:00:00+00 |          45 |      689590.5 |    0.04759 |     0.04769
 ETH-USD    | 2026-12-12 21:00:00+00 |        1003 |  324.60972968 |    1463.02 |     1465.26
 LTC-USD    | 2026-12-12 21:00:00+00 |         457 | 1387.41852384 |     39.675 |      39.867
 SOL-USD    | 2026-12-12 21:00:00+00 |         666 | 3537.17967508 |      57.46 |       57.56
 XRP-USD    | 2026-12-12 21:00:00+00 |         461 | 207121.537488 |     0.7801 |      0.7819
(6 rows)

== 3. crash: docker compose kill taskmanager, then up -d --no-deps taskmanager
 Container streamagg-taskmanager-1 Killing 
 Container streamagg-taskmanager-1 Killed 
after kill: completed checkpoints=20, job exceptions=0 before the kill
 Container streamagg-taskmanager-1 Starting 
 Container streamagg-taskmanager-1 Started 
after: state=RUNNING, completed checkpoints=21, job exceptions=1
recovery_s=52.5
== 4. independent REST oracle on the last 10 final minutes
watermark 2026-12-12T21:32:16Z: waiting for it to pass 2026-12-12T21:42:00Z
watermark 2026-12-12T21:42:00Z; range 2026-12-12T21:22:00Z to 2026-12-12T21:32:00Z
REST ORACLE REPORT: [2026-12-12T21:22:00Z, 2026-12-12T21:32:00Z)
Products: BTC-USD, ETH-USD, SOL-USD, XRP-USD, DOGE-USD, LTC-USD

Per-product summary:
product_id pages  trades trade_ids                 gaps rest_rows serve_rows
BTC-USD       12    5958 1183957048..1183963005       0        10         10
ETH-USD        2    1069 863138098..863139166         0        10         10
SOL-USD        2     720 366349812..366350531         0        10         10
XRP-USD        1     507 262131527..262132033         0        10         10
DOGE-USD       1      46 176637722..176637767         0        10         10
LTC-USD        1     491 203302885..203303375         0        10         10

Trade ID contiguity gaps (0):
  none

Rows only in REST (0):
  none

Rows only in serve (0):
  none

Rows with differing columns (0):
  none

SUMMARY: rest_rows=60 serve_rows=60 only_in_rest=0 only_in_serve=0 differing_rows=0 gaps=0
rest_oracle exit=0
== 5. dqkit: DQ_CHECKS_DIR=dq/checks uv run python -m dqkit run
correction_lost 0
notional_bounds 0
ohlc_bounds 0
recon_counts 0
scale_overflow 0
trade_id_gap 0
window_contiguity 0
dqkit exit=0
== 6. obskit: latest watermark_lag_s, serve_lag_s, stuck_records in ops.metric
      name       |          observed_at          | value 
-----------------+-------------------------------+-------
 serve_lag_s     | 2026-12-12 21:42:10.808537+00 |   0.0
 stuck_records   | 2026-12-12 21:42:10.810182+00 |   6.0
 watermark_lag_s | 2026-12-12 21:42:07.995469+00 |  25.0
(3 rows)
```
