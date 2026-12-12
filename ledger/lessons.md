# Lessons

Recurring failure patterns. Newest on top. Each: pattern, why, the check that now catches it.

## exactly-once-aggregations
- L-016 (2026-12-12, M4.2 README build, commits 719d4b2 21:43, e113c19 21:44, 74445cc 22:02; trace ends 18:09:11): the build, the Sol fact-check delegate and the M4.2-fix run left no trace rows, so the tracer could not name the run_id, model or skills behind those commits. I-008 covers external delegates only; this is the main and results-capturer runs too. Rule: a commit made by an agent run is recorded with that run's run_id and skills (commit body or STATE.md line) before the next tracer pass, and a run with no trace rows is marked unverified, not passed.
- L-015 (2026-12-12, M4.2 README at 719d4b2 line 685): the README said "Trades are not redistributed in this repository", while the repo tracks real trade records (docs/evidence/M3.1/live/trades-first-record.txt, a trade example in docs/interfaces.md) and the Coinbase market-data terms were unfetched (HTTP 403). Only the Sol fact-check caught it (ledger/reviews/M4.2-factcheck-sol.md line 179, publication blocker). Rule: before a README or licence line says what data may or may not be shared, run `git ls-files` on the data paths it names, quote the provider's terms, and write "unverified" where the terms cannot be fetched; never state a permission the repo does not show.
- L-011 (2026-12-12, M3.2 lead probe, docs/evidence/M3.2/report.md line 48): a count probe seeked with `offsets_for_times(10:24)` and read BTC 6,632 instead of the full count. Inferred cause: the timestamp index assumes timestamps rise along the log, and event-time trades do not. Rule: count from offset 0 and filter by event time; never seek a count with `offsets_for_times`. Brief change: template rule added.
- L-010 (2026-12-12, M3.2 and M4.1, delegates 10:39:56 and 10:45:44; quota failure in STATE 10:50-10:56): two briefs went to the same external provider six minutes apart, and the second was started before the first's quota failure was known. Rule: when one delegate to a provider fails on quota, reroute every other brief on that provider the same minute to the PLAN fallback; an external delegate writes its partial files to the worktree as it goes and returns their paths on any quota error.
- L-009 (2026-12-12, M1.4 and M1.8 fix rounds: etl a57dd4d0 99 calls 09:05-10:27, etl aef1169b 72 calls 09:05-09:32, trace agent_id rows): a fix round carrying six or more findings went over the 60-call budget. Rule: one fix round is one finding or one file; at 45 calls the agent stops and hands back the open findings. Brief change: template budget rule added.
- L-008 (2026-12-12, M2.1 pipeline-tester, trace rows 10:33:35 and 10:33:36; first seen as M1 row 525): a worktree spawn that Reads `.claude/skills/<name>/SKILL.md` through the worktree path gets "File does not exist" because the worktree has no `.claude/skills`. The same skill read through the main-repo absolute path succeeded (10:45:34). Rule: load a SKILL.md by the main-repo absolute path with Read; the Bash guard does not apply to Read. Brief change: template Skills line rule added.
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
- L-007 (2026-12-12, lead): pushed e3bca50 and the M3.2 commit after linting only the changed files; new files under docs/figures/src
  failed `ruff check .`, which CI runs on the whole repo. Rule: before every push run exactly what CI runs
  (`uv run ruff check . && uv run pytest tests/unit -q`), not a per-file subset.
- L-012 (2026-12-12, lead on tracer output): skills preloaded by an agent's frontmatter `skills:` list leave no Skill row
  in the trace; the tracer flagged pipeline-testing and cicd-data as skipped. Rule for the tracer: read each agent's
  frontmatter (.claude/agents/**/<type>.md) and count its `skills:` as loaded before flagging a skip.
- L-013 (2026-12-12, M3.1 latency): the TaskManager dies with OutOfMemoryError: Metaspace after many job submissions in one
  container (chaos/drills resubmit the job each run; the standby died the same way, exit 239). Live runs submit once.
  Rule for drill and chaos briefs: restart the taskmanager before each drill or interval run; record any exit 239.
- L-014 (2026-12-12, M3.1 drills): a lone Flink REST metric read can be stale (metrics are fetched asynchronously);
  read twice and use the fresh value (drill.py watermark_ms fix). Starting a profile service with `compose up` without
  `--no-deps` recreated the jobmanager and dropped the running job: always `--no-deps` for services next to a live job.
- L-017 (2026-12-12, lead, trace gap 18:09 to 22:05): the trace hook writes to the project its workspace `.claude` symlink points at. The symlink was repointed to llm-safe-semantic-layer at 18:09, so 302 rows (trace.jsonl rows 2630-2931, `recovered_from` set) went to the wrong ledger and were recorded as missing for four hours. Rule: after each run, check that the run's rows appear in this project's `ledger/trace.jsonl` (`grep -c <run_id or agent_id>`); a run with zero rows is untraced, not clean.
