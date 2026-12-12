# Reviewer brief

Every reviewer (Neon, Sol, Sonnet, Fable) reads this before a verdict.

## What this project is
DE-05: exactly-once streaming aggregations on real Coinbase Exchange trades. Coinbase websocket -> `ingest` ->
Kafka `trades` -> PyFlink 1-min event-time windows (RocksDB, checkpoints, 2PC Kafka sink) -> Kafka `agg_1m` ->
`serve` (read_committed, upsert + offsets in one Postgres txn) -> `serve.agg_1m` + hourly/daily rollups.
Late trades -> `trades_late`; Spark batch oracle recomputes a day from `trades` and corrects the serving table.

## What good means here
- Each trade affects each output row exactly once across any crash: no duplicate, no missing, no double-applied
  correction. The proof is a diff against a batch oracle, not an argument.
- Event time is the only clock inside a window. Replays give identical rows.
- Code a principal engineer would sign: small, typed at boundaries, no class without two callers, no framework,
  SQL a human would write. Simpler beats clever (ponytail).

## Checks the reviewer must run
1. Read the unit's diff and the connected code, not only the diff.
2. Run the unit's own test command from the handoff; report exit code and counts.
3. For any exactly-once claim, name the crash point that would break it and the test or drill that covers it.
4. Findings: blocking (wrong result, data loss, duplicate, unsafe SQL) vs later. Max 10 findings, each with
   file:line and a one-line failure scenario. Never patch.
