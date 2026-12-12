# Lessons

Recurring failure patterns. Newest on top. Each: pattern, why, the check that now catches it.

## exactly-once-aggregations
- L-002 (2026-12-12, M1.1 verify): an infinite restart strategy turns a failing job into RESTARTING forever; `flink run` attached never returns. Rule: after any submit, read job state and `/jobs/<id>/exceptions` from REST within one minute; never wait on an attached run.
- L-001 (2026-12-12, M1.1 verify): apache/kafka writes to /tmp/kraft-combined-logs unless KAFKA_LOG_DIRS is set; the named volume was unused and a container recreate wiped every topic. Rule: a stateful container's volume is proven by a restart test (`compose restart` then read the state back), not by reading compose.

## Inherited from replay-engine (DE-04), still binding
- I-001 (L-001): pstack `poteto-mode`/`principle-*`/`tdd` refuse the Skill tool; load by Read of SKILL.md.
- I-002 (L-003): two vendors each found blocking design issues the other missed; one-way-door designs get two-vendor review.
- I-003 (L-005): `ok:true` in the trace only means the tool returned; read the command's real output.
- I-004 (L-011, L-021): no spawn without a PLAN.md row; a milestone is not closed until its PLAN reviewer's verdict is in `ledger/reviews/`.
- I-005 (L-012, L-017): every brief and every Workflow `agent()` prompt carries `TRACE_CONTEXT run_id=...`; the agent prints it in its first Bash call.
- I-006 (L-013): never poll task output files or sleep; wait for the notification.
- I-007 (L-016, L-020): parallel code-writing agents run in worktrees; mutation checks run on a committed fix.
- I-008 (L-018): external-provider delegates (Neon, Sol) write no trace rows; their handoff lists tool-call count and skills.
- I-009 (L-019): an agent loads every skill its definition and PLAN row list, and names each Skill call in the handoff.
- I-010 (lakehouse, replay-engine): verify loops cost hours. One review round per milestone; a second round only for a blocking finding.
