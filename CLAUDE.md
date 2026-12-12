# exactly-once-aggregations (DE-05)

Exactly-once streaming aggregations on real Coinbase trades: Kafka 4 + PyFlink + Postgres 17, Spark for the batch
oracle. Objective, expected result and owner table: `PLAN.md`. Design: `docs/design.md`. Interfaces: `docs/interfaces.md`.

## Every agent, every task
- Read your `PLAN.md` row. Load each listed skill with the Skill tool before writing code. Skills the Skill tool
  refuses (`poteto-mode`, `principle-*`, `tdd`) are loaded by reading `.claude/skills/<name>/SKILL.md` with Read.
  The governor checks `ledger/trace.jsonl`; a skipped skill is a send-back.
- First Bash call prints `TRACE_CONTEXT agent=<your agent type> run_id=<run_id from the brief>`.
- Code style: `ponytail` while writing, `ponytail-review` on your diff before handoff. Process: `poteto-mode`.
- Handoff in the `agent-contract` shape (Status, Changed, Checks with command + exit code, Test RED/GREEN,
  Problems noticed, Open). Max 15 lines.
- Simple beats clever: no class without two callers, no config without two values, no comments that restate code.
- SQL reads like a human wrote it: lowercase keywords, CTEs over nesting, explicit column lists, parameters only.
- Event time is the only clock inside a window; never `now()` in aggregation logic.
- Run only the tests of the unit you changed (`uv run pytest tests/unit/test_<x>.py -q`).
- Start every Bash command with `cd /home/user/Downloads/Vertical/exactly-once-aggregations &&`.
- Scratch files go to your scratchpad, never `/tmp` root. Never poll or sleep; wait for notifications.
- Commit locally per green unit, `type(scope): summary`. Never push; the lead pushes.

## Layout
`src/streamagg` services (ingest, serve, flink job, spark oracle), `src/obskit` observability library,
`src/dqkit` + `dq/checks` data-quality checks, `sql/` migrations, `docker/` images, `tests/` unit + integration,
`scripts/` chaos and drills, `ledger/` state, trace, governance, lessons, `docs/` design, evidence, figures.

## Session start
Resume from `ledger/STATE.md`.
