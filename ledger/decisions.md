# Decisions (lead rulings)

| Id | Date | Decision | Why | Reverse if |
|---|---|---|---|---|
| D-001 | 2026-12-12 | Kafka is the only queue; no RabbitMQ | 2PC sink and replay from offsets need a log, not a queue | a consumer needs per-message routing Kafka cannot give |
| D-002 | 2026-12-12 | PyFlink 2.3.1 + flink-sql-connector-kafka 5.1.0-2.3, Kafka 4.4.0, Postgres 17, Spark 4.0.5 for the batch oracle | source cards F1-F4, K1, S1 (fact-check 48/0/2) | the M1.4 spike cannot show commit-on-checkpoint within one day -> alternative C (plain Python) |
| D-003 | 2026-12-12 | ingest producer is transactional, not only idempotent (design s4) | idempotence holds within one producer session (K6); a batch in flight at a crash can duplicate after REST fill | - |
| D-004 | 2026-12-12 | `trade_count` is the row version, not a fire revision (design s6) | monotonic per window under late fires and orders Spark corrections; window_state on the aggregate path is unverified (F12) | - |
| D-005 | 2026-12-12 | third Python container `watch` (obskit monitor) accepted | observability must run when serve is down | - |
| D-006 | 2026-12-12 | `agg_1m` and `trades_late` on 1 partition | ~6 rows/min; one partition keeps serve's offset logic trivial | output > 1k rows/s |
| D-007 | 2026-12-12 | Primary sources widened: docs.cdp.coinbase.com, docs.confluent.io + librdkafka repo (client maintainer), Maven Central, PyPI, Docker Hub (artifact registries, versions only) | they are the vendors' own docs or the registries that publish the artifacts | - |
| D-008 | 2026-12-12 | obskit drops `late_dropped`; late signal is `late_trades_10m` from `trades_late` | PyFlink window_operator.py:422-425 counts numLateRecordsDropped only without a late side output; this job has one, so the counter can never move | side output removed |
| D-009 | 2026-12-12 | Figures: stack-diagram skill used for its logo pipeline (official logos), not its graph-paper template; house style is figure-style.md (Grootendorst) | the user asked for both the skill and the Grootendorst style exactly; where they conflict, the explicit style wins; design-reviewer (Neon) rules on fidelity | Neon review rules the template is required |
