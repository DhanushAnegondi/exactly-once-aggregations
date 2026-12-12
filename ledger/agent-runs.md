# Agent runs (tracer)

Per-milestone tables from ledger/trace.jsonl.

## M0-M1

Source: `ledger/trace.jsonl` rows 1-1238 (rows 1239 onward are this tracer's own run). 1189 tool calls, 31 `ok:false`, 27 SubagentStart, 24 SubagentStop. Sessions: ca2d47e3 (main M0-M1 run), 1cae3d00 (one data-quality-checker and a second lead), c7641e13, 86a2618d, cce1380a (lead only).

| agent | agent_id | run_id (TRACE_CONTEXT echo) | echo in 1st Bash | calls | failed | Skill calls | files written (Write/Edit) | identical Bash 3+ |
|---|---|---|---|---|---|---|---|---|
| lead | - | - (no echo needed) | n/a | 477 | 8 | stack-diagram | 20 | 0 |
| docs-researcher | a9c68051 | M0.2 | yes | 91 | 0 | research | 5 | 0 |
| data-architect | a382a0d0 | M0.3 | yes | 31 | 0 | streaming, hld-principles | 2 | 0 |
| fact-checker | ae4037f4 | M0.2-fc | yes | 23 | 0 | official-docs-only, verification-gate | 0 | 0 |
| data-reviewer | a6f84321 | M0.3-review-opus | yes | 16 | 0 | streaming, sql-standards | 0 | 0 |
| data-engineer | af8e3753 | M1.1 | yes | 37 | 1 | orchestration, official-docs-only, ponytail, ponytail-review | 2 | 0 |
| data-architect | af3cabad | M0.3-rev | yes | 37 | 0 | streaming, hld-principles | 1 | 0 |
| code-reviewer | a37bc8d9 | M1.1-review | yes | 11 | 0 | verification-gate | 0 | 0 |
| db-developer | ac67ac00 | M1.2 | yes | 18 | 2 | sql-standards, ponytail, ponytail-review | 0 | 0 |
| python-agent | a64bb969 | M1.0-trade | yes | 11 | 1 | lld-principles, ponytail, ponytail-review | 0 | 0 |
| etl-developer | adbd51ba | M1.4 | yes | 75 | 2 | streaming, de-design-principles, ponytail, debugging, ponytail-review | 2 | 0 |
| etl-developer | a71b2003 | M1.5 | yes | 48 | 4 | streaming, python-standards, ponytail-review | 3 | 2 (see loops) |
| python-agent | aba1b696 | M1.6 | yes | 44 | 1 | lld-principles, design-patterns, ponytail, ponytail-review | 12 | 0 |
| etl-developer | abba4884 | M1.3 | yes | 68 | 1 | python-standards, streaming, ponytail, ponytail-review | 7 | 0 |
| data-quality-checker | a032e7c3 | M1.7 | yes | 46 | 4 | sql-standards, ponytail, ponytail-review | 11 | 0 |
| etl-developer | a5a331f4 | M1.8 | yes | 59 | 5 | spark-engineering, ponytail, ponytail-review | 10 | 0 |
| data-reviewer | aac24faf | M1.7-review | yes | 12 | 0 | streaming | 0 | 0 |
| code-reviewer | a854b86f | M1.6-review | yes | 12 | 0 | verification-gate | 0 | 0 |
| code-reviewer | a2ecfe94 | M1.5-review | yes | 8 | 0 | verification-gate | 0 | 0 |
| code-reviewer | abe3defc | M1.3-review | yes | 7 | 0 | verification-gate | 0 | 0 |
| code-reviewer | aa752f53 | M1.8-review | yes | 16 | 0 | verification-gate | 0 | 0 |
| data-reviewer | af930a99 | M1.4-review | yes | 7 | 0 | streaming | 0 | 0 |
| data-quality-checker | ad5e4ea4 (session 1cae3d00) | none | NO (1st Bash at row 1178 has no echo) | 18 | 1 | none | 0 | 0 |
| etl-developer | a57dd4d0 | M1.4-fix | yes | 6 | 0 | streaming, de-design-principles, debugging, ponytail | 0 | 0 |
| python-agent | aa6957a5 | M1.6w-fix | yes | 6 | 1 | lld-principles, ponytail | 0 | 0 |
| etl-developer | aef1169b | M1.8-fix | yes | 5 | 0 | spark-engineering, ponytail | 0 | 0 |

Lead also ran 3 Workflows (rows 13, 452, 1218), 5 Agent calls (273, 284, 351, 365, 1198), 8 `t3_background_wait` (1 failed) and 2 `request_secret` (rows 5, 239).

Untraced (no trace rows, I-008): 10 `delegate_task` calls from lead: Neon gemini-4-neon x7 (rows 138, 211, 267, 434, 446, 923, 1128), Sol gpt-6.2-sol x1 (row 268), Sonnet claudeAgent x2 (rows 140, 597). Their results show only in lead rows.

Open at trace end (SubagentStart, no SubagentStop): etl-developer a57dd4d0 (row 1219), etl-developer aef1169b (row 1220), python-agent aa6957a5 (row 1221). Status unverified; read their output.

Spawn check: 24 of 25 traced subagents echoed TRACE_CONTEXT in the first Bash. The miss is data-quality-checker ad5e4ea4 (rows 1174, 1178).

Failure patterns (16 of 31 failed rows):
- Worktree guard, 12 rows (557, 577, 587, 590, 610, 634, 657, 658, 759, 789, 790, 906): a worktree-isolated agent's Bash that cds to or runs git in the main repo is refused. Root cause: brief `cd <root>` rule pointed at the main repo. See L-003.
- psql missing, 2 rows (476, 1181): exit 127. Root cause: psql not installed on host. See L-004.
- pkill self-match, 2 rows (908, 1121): exit 144. Root cause: pkill pattern also appears in its own command, so the shell was killed (mechanism inferred from exit code). See L-005.

Other failed rows (one-off, root cause in one line, no lesson):
- 10 lead: git author identity unset at the time (repo config is set now).
- 148 lead: gh repo name not found (404); wrong owner or name.
- 173 lead: exit 1 from grep on ci.yml; no match, benign.
- 320 lead: mysql connector traceback in DE-essentials-mysql venv; import/config error.
- 353 data-engineer: `docker run alpine` pulled image, rmdir in mount failed; image not local.
- 463 db-developer: unbalanced backtick in the bash command; eval unexpected EOF.
- 479 python-agent: exit 1 from ruff lint finding (FURB157), real finding, not a tool fault.
- 525 etl-developer a5a331f4: Read of poteto-mode SKILL.md via worktree path that does not exist; I-001 load path.
- 537 etl-developer a71b2003: exit 2 from grep/sed on docs path; error text does not name the cause (unverified).
- 604 lead: chained command exit 1 after a clean git status; failing step not identified.
- 720 etl-developer adbd51ba: exit 1 from ruff I001 import order, real finding.
- 880 lead: exit 1 from `ls ~/.config/ruff` on a missing config; benign.
- 1041 lead: `tail` invalid option in a chained command.
- 1110 lead: t3_background_wait task_not_found; task was not running on this thread.
- 1223 python-agent aa6957a5: exit 2 from a grep at the end of its chain; cause not named (unverified).

Loops (3+ identical Bash in one agent): etl-developer a71b2003 ran `git checkout src/streamagg/serve.py` 3 times (rows 797, 799, 805) and the same PGPASSWORD pytest line 3 times (rows 776, 783, 795), each run separated by a source edit. Judged edit-and-rerun cycles, not stuck loops: every call returned ok and the file changed between calls. No agent hit 60 calls.

Brief rule check: I-005 repeat (data-quality-checker ad5e4ea4). Brief-template rules added for worktree root and TRACE_CONTEXT.
