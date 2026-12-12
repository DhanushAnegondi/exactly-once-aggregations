# Lessons

Recurring failure patterns. Newest on top. Each: pattern, why, the check that now catches it.

## exactly-once-aggregations
- L-006 (2026-12-12, M2.2, CI run 48956095339): an unquoted 2^63-1 in GitHub Actions service `env` is parsed as a float (9.22337203685478E+18); the broker refused to start, every step skipped. The agent's `docker run` proof bypassed Actions' YAML parsing. Rule: quote every large or numeric-looking env value in workflow YAML, and the CI gate is a real GitHub run, never a local imitation.
- L-003 (2026-12-12, M1.5-M1.8 trace rows 557, 577, 634, 759, 790): a worktree-isolated agent is refused any Bash that cds to or runs git in the main repo; the brief's `cd <root>` rule named the main repo. Rule: in a worktree spawn, the brief's Root is the worktree path and every Bash stays inside it. Check: 12 refusals in the trace.
- L-004 (2026-12-12, M1.2 and M1.7 trace rows 476, 1181): `psql` is not installed on this host (exit 127). Rule: run `command -v psql` once, or run SQL through `docker exec <db container> psql`, before writing a psql line.
- L-005 (2026-12-12, M1.4 and M1.8 trace rows 908, 1121): `pkill -f PATTERN` whose PATTERN also appears in the same bash command killed the calling shell (exit 144; mechanism inferred from the exit code). Rule: stop test processes by PID file, or by a pattern absent from the command text.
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
- L-007 (2026-12-12, lead): pushed e3bca50..4c2 after linting only the changed files; new files under docs/figures/src
  failed `ruff check .`, which CI runs on the whole repo. Rule: before every push run exactly what CI runs
  (`uv run ruff check . && uv run pytest tests/unit -q`), not a per-file subset.
