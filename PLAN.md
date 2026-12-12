# PLAN: DE-05 Exactly-once streaming aggregations

Tier: High - new project, one-way doors (engine, topics, serving schema), money-like numbers.

## Objective
Prove, on real live trades from the Coinbase Exchange public feed, that a streaming job turns every trade into
per-product 1-minute, hourly and daily aggregates **exactly once**: no trade counted twice, none lost, across
crashes of the job, the broker and the database writer, and that the stream agrees with a batch recompute.

## Expected result (definition of done)
1. `make up` starts Kafka 4 (KRaft), Flink (JobManager + TaskManager, PyFlink job), Postgres 17 and the two Python
   services locally. Spark runs on demand for the batch oracle. Nothing else.
2. Data path, no raw event stored in a database:
   Coinbase websocket -> `ingest` (gap-free, dup-free per product by `trade_id`) -> Kafka `trades` ->
   PyFlink event-time 1-min tumbling windows (watermarks + idleness, RocksDB state, 10 min allowed lateness,
   late side output) -> Kafka `agg_1m` via the 2PC exactly-once sink -> `serve` (read_committed, upsert + offsets in
   one Postgres transaction) -> `serve.agg_1m`, with hourly and daily rollups by product.
3. Late path: trades later than allowed lateness go to Kafka `trades_late`; a Spark batch job recomputes a day from the
   archived `trades` topic, diffs it with the serving table and upserts corrections. After correction, stream equals
   batch exactly (count, volume, notional, open, high, low, close per product and minute).
4. Chaos proof: 20 forced failures (TaskManager kill, broker kill, serve kill) during a replay of captured real
   trades give 0 duplicate and 0 missing outputs against the batch oracle. Drills for the spec's failure table:
   idle partition, zombie TaskManager (fencing), transaction timeout, late burst, savepoint redeploy.
5. Measured curve: p99 event-to-committed-output latency vs checkpoint interval (5, 10, 30, 60 s).
6. `obskit` (importable observability library: gap/missing-value checks, Flink checkpoint + watermark metrics,
   consumer lag, alerts to `ops.alert`, log and webhook) and `dqkit` (SQL + Python checks found through
   `DQ_CHECKS_DIR`) are used by the services and the gate. No Great Expectations, no Soda.
7. Independent oracle: an agent on another vendor recomputes a live window range straight from Coinbase REST
   `/products/{id}/trades` with its own code and matches `serve.agg_1m`.
8. CI on GitHub: lint, unit tests, integration tests against Postgres + Kafka services. Green.
9. README in the lakehouse/replay-engine pattern: stack diagram, internal figures (agent-harness article style),
   evidence, demo.

## Non-goals (100x simple)
No RabbitMQ (Kafka is the queue: the 2PC sink and replay need it), no Avro/Schema Registry (JSON + a versioned
contract test), no Prometheus/Grafana (obskit reads Flink's REST API), no S3/MinIO (checkpoints on a local volume),
no Airflow, no Kubernetes. No rescale 8 -> 16 (one TaskManager on a laptop). One review round per milestone.

## Owners, skills, models
Governor (Fable) audits each handoff against this table using `ledger/trace.jsonl`; tracer (Haiku) keeps
`ledger/agent-runs.md` and turns mistakes into lessons. A handoff that skipped a listed skill or reviewer is sent back.
pstack: every builder reads `poteto-mode` (SKILL.md) and the named `principle-*` leaves.

| # | Task | Agent | Skills (must load) | Model | Reviewer |
|---|---|---|---|---|---|
| M0.1 | Install skills/agents from upstream, provenance, harness, repo | lead | `apiv-method`, `stack-selection` | Opus | - |
| M0.2 | Source cards: PyFlink windows/lateness/Kafka EOS sink, Kafka txns, Coinbase feed, Spark Kafka batch | `docs-researcher` | `official-docs-only`, `research` | Sonnet | `fact-checker` (Sonnet) |
| M0.3 | Design: grain, keys, topics, write paths, 2 costed alternatives, failure table, DDL, interfaces | `data-architect` | `de-design-principles`, `streaming`, `data-modeling`, `hld-principles`, `poteto-mode`, `principle-make-operations-idempotent` | Opus | `data-reviewer` (Neon) + Sol |
| M1.1 | Compose, Flink/PyFlink image, Makefile, env | `data-engineer` | `orchestration`, `official-docs-only`, `ponytail` | Sonnet | `code-reviewer` (Sonnet) |
| M1.2 | DDL + migrations | `db-developer` | `db-development`, `sql-standards` | Sonnet | `data-reviewer` |
| M1.3 | `ingest`: websocket -> Kafka, gap fill, resume, capture/replay | `etl-developer` | `pipeline-design-patterns`, `python-standards`, `streaming`, `ponytail`, `poteto-mode`, `tdd` | Opus | `code-reviewer` + `ponytail-review` |
| M1.4 | PyFlink job: watermarks, windows, lateness, side output, 2PC sink, RocksDB | `etl-developer` | `streaming`, `de-design-principles`, `ponytail`, `poteto-mode` | Opus | `data-reviewer` (Neon) |
| M1.5 | `serve`: read_committed consumer, upsert + offsets in one txn | `etl-developer` | `pipeline-design-patterns`, `streaming`, `python-standards`, `principle-make-operations-idempotent` | Sonnet | `code-reviewer` |
| M1.6 | `obskit` library | `python-agent` | `python-standards`, `lld-principles`, `design-patterns`, `ponytail` | Sonnet | `code-reviewer` |
| M1.7 | `dqkit` + SQL checks | `data-quality-checker` | `data-quality`, `sql-standards`, `ponytail` | Sonnet | `data-reviewer` |
| M1.8 | Spark batch oracle + correction | `etl-developer` | `spark-engineering`, `ponytail` | Sonnet | `code-reviewer` |
| M2.1 | Pipeline tests + chaos/drill harness | `pipeline-tester` | `pipeline-testing`, `software-testing`, `principle-test-behavior-not-implementation` | Sonnet | `ponytail-review` on tests |
| M2.2 | CI workflow | `cicd-engineer` | `cicd-data` | Sonnet | `code-reviewer` |
| M3.1 | Live run, chaos x20, drills, latency curve | `pipeline-maintainer` | `pipeline-operations`, `verification-gate`, `principle-prove-it-works` | Opus | Fable gate |
| M3.2 | Independent oracle from Coinbase REST | Neon (`gemini-4-neon`) | `fact-checker` brief | Neon | - |
| M4.1 | Stack diagram + internal figures | `diagram-maker` | `stack-diagram`, `diagram-design` | Sonnet | `design-reviewer` (Neon) |
| M4.2 | README, evidence, demo | `results-capturer` | `results-capture`, `whiteboard`, `verification-gate` | Sonnet | `fact-checker` (Neon) |
| Gate | Final acceptance | `governor` | `verification-gate`, `agent-contract` | Fable | - |

Fallback: if Neon or Sol is out of quota, the same brief runs on Sonnet (review) or Opus (critical).

## Commit policy
One commit per green unit (`type(scope): summary`). Push to `github.com/DhanushAnegondi/exactly-once-aggregations`
only after `make check` passes; GitHub holds working code only.
