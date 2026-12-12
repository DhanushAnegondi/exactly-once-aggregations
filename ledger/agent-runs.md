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

## M2-M4.1

Source: `ledger/trace.jsonl` rows 1239-1979 (09:05:04 to 11:13:21 UTC; tracer run 2026-12-12-tracer-M2-M4.1 started at 11:13:13). 749 rows: 689 PostToolUse, 20 PostToolUseFailure, 19 SubagentStart, 21 SubagentStop. Lead 164 calls (138 Bash, 7 Workflow, 3 Agent, 3 delegate_task, 1 Write). Subagent PostToolUse rows: 525 across 18 agent runs listed below. Models: the lead's Agent rows give cicd-engineer and code-reviewer `sonnet`; workflow-spawned models are not in the trace, so the PLAN model is listed as "plan". Every run listed has a TRACE_CONTEXT first Bash, except the three M1 fix-round agents (aef1169b, a57dd4d0, aa6957a5), whose echo is in the M0-M1 section.

Neon and Sol delegates (`mcp__t3-code__delegate_task`) write no trace rows (I-008). Lead delegate rows: M1.4 review at 10:32:30 (result in ledger/reviews/M1.4-neon.md, earlier), M3.2 oracle at 10:39:56 (quota failure, partial scripts), M4.1 design review at 10:45:44 (quota, replaced by Sonnet workflow at 10:47:37).

| agent | run_id (TRACE_CONTEXT) | model | window | calls | failed | Skills loaded (Skill tool or SKILL.md Read) | Required by PLAN / CLAUDE.md | missing | loops | status |
|---|---|---|---|---|---|---|---|---|---|---|
| cicd-engineer a25f8133 | 2026-12-12-M2.2 | sonnet | 09:05:13-09:09:01, 3 starts (09:05:13, 09:06:09, 09:08:47) | 25 | 3 | ponytail | cicd-data; ponytail-review on diff; poteto-mode | cicd-data, ponytail-review, poteto-mode | none (see resumes) | stopped, CI green (runs 48956411504, 48956617768) |
| code-reviewer a6aedbcb | 2026-12-12-M1.6w-fix-review | plan | 09:10:21-09:11:37 (1m16) | 11 | 0 | verification-gate | verification-gate | none | none | stopped |
| code-reviewer a5e591c8 | 2026-12-12-M2.2-review | sonnet | 09:14:15-09:14:45 (30s) | 6 | 0 | cicd-data, verification-gate | code-reviewer for M2.2 | none | none | stopped |
| code-reviewer a8fe65d3 | 2026-12-12-M1.8-fix-review | plan | 09:32:18-09:38:00 (5m42) | 14 | 0 | verification-gate | verification-gate | none | none | stopped |
| etl-developer aef1169b (M1.8 fix) | M1 fix echo in M0-M1 section | plan | 09:05-09:32 (open at M1 close) | 72 | 3 | ponytail-review (window only) | spark-engineering, ponytail | none in window | Edit of 3 files 4-5x (edit-and-rerun, not a loop) | stopped 09:32; over 60 calls |
| etl-developer a57dd4d0 (M1.4 fix) | M1 fix echo in M0-M1 section | plan | 09:05-10:27 (open at M1 close) | 99 | 2 | ponytail-review (window only) | streaming, de-design-principles, ponytail, poteto-mode | poteto-mode not loaded in window | none | stopped 10:27; over 60 calls |
| python-agent aa6957a5 (M1.6 fix) | M1 fix echo in M0-M1 section | plan | 09:05-09:10 (open at M1 close) | 28 | 2 | ponytail-review | lld-principles, python-standards, ponytail | none in window | none | stopped 09:10 |
| diagram-maker ab67a5bc | 2026-12-12-M4.1 | plan | 10:33:31-10:42:11 (8m40) | 41 | 0 | stack-diagram, diagram-design | stack-diagram, diagram-design | none | none | stopped, figures merged e9c299a |
| pipeline-tester a6c6a57f | 2026-12-12-M2.1 | plan | 10:33:32-10:43:35 (10m03) | 56 | 5 | software-testing, ponytail, ponytail-review; Read failed x2 for poteto-mode and principle-test-behavior (worktree path) | pipeline-testing, software-testing, principle-test-behavior-not-implementation; poteto-mode (CLAUDE.md) | pipeline-testing, poteto-mode, principle-test (both Reads failed) | none | stopped, merged 9f3a47b |
| code-reviewer a9f4b75e | 2026-12-12-M2.1-review | plan | 10:43:35-10:44:23 (48s) | 8 | 0 | pipeline-testing, verification-gate | code-reviewer for M2.1 | none | none | stopped, review SHIP WITH FIXES |
| pipeline-tester a8836457 | 2026-12-12-M2.1-fix | plan | 10:45:30-10:51:59 (6m29) | 27 | 1 | software-testing, ponytail, ponytail-review, principle-test-behavior (Read ok) | pipeline-testing, principle-test-behavior-not-implementation | pipeline-testing, poteto-mode | none | stopped; fail 10:50:09 pkill exit 144 (L-005 repeat) |
| design-reviewer a7c27a87 | 2026-12-12-M4.1-design-review | sonnet (Neon fallback) | 10:47:37-10:50:05 (2m28) | 24 | 0 | taste-keeper, verification-gate | design-reviewer (Neon, fallback Sonnet) | none | none | stopped |
| diagram-maker a5e10d29 | 2026-12-12-M4.1-fix | plan | 10:50:41-10:59:59 (9m18) | 41 | 1 | diagram-design, verification-gate, stack-diagram (Read ok) | stack-diagram, diagram-design | none | none | stopped; fail 10:50:49 exit 2 (cause unverified) |
| code-reviewer a14323fa | 2026-12-12-M2.1-recheck | plan | 10:51:59-10:52:44 (45s) | 8 | 1 | pipeline-testing, verification-gate | code-reviewer for M2.1 re-check | none | none | stopped; exit 1 at 10:52:23 is the intended mutation RED, benign |
| fact-checker ad4325bc | 2026-12-12-M3.2-opus | opus (Neon fallback) | 10:56:34-11:00:12 (3m38) | 22 | 0 | verification-gate, agent-contract | fact-checker brief (M3.2) | none | none | stopped; ledger/reviews/M3.2-fact-check.md |
| design-reviewer a7b33f75 | 2026-12-12-M4.1-recheck | sonnet | 10:59:59-11:01:35 (1m36) | 18 | 1 | verification-gate | design-reviewer | none | none | stopped; exit 1 at 11:00:07 grep over figure HTML (cause unverified) |
| data-reviewer a1b8c96b | 2026-12-12-M3.2-refute | opus | 11:00:13-11:03:44 (3m31) | 18 | 0 | data-quality | data-reviewer (M3.2 refute) | none | none | stopped |
| pipeline-maintainer a266a2e2 | 2026-12-12-M3.1-live | plan (Opus) | 11:13:01 start, no end row | 10 | 0 | verification-gate, ponytail, principle-prove-it-works (Read ok) | pipeline-operations, verification-gate, principle-prove-it-works | pipeline-operations | none | async, no SubagentStop in trace; output unverified |
| lead | - | opus | 09:05-11:13 | 164 | 1 | none (no Skill calls; governor-facing skills not invoked in window) | - | - | Bash across the window: no identical command 3+ times | - |

Failure rows (20), by cause in one line each:
- 10 worktree guard refusals: 09:05:16 etl aef1169b, 09:05:19 and 09:05:39 cicd a25f, 09:06:50 and 09:07:32 python aa6957a5, 09:10:13 and 09:10:36 etl aef1169b, 10:36:57, 10:40:24, 10:43:01 pipeline-tester a6c6. The brief template's `Root:` line names the main repo, so a worktree spawn copies the wrong root. L-003 repeat.
- 2 Read misses: 10:33:35 and 10:33:36 pipeline-tester read `.claude/skills/<name>/SKILL.md` under the worktree path, which has no `.claude/skills`. Same as the M1 row 525. Pipeline-tester read the same skill by the main-repo path at 10:45:34 and it worked. L-008.
- 1 pkill self-match, exit 144, 10:50:09 pipeline-tester: `pkill -f "pytest tests/unit/test_chaos"` in the command that contains that text. L-005 repeat.
- 2 real lint findings: 09:09:00 etl (ruff format, test_flink_job.py), 10:11:22 etl (ruff I001). Real findings, not tool faults.
- 1 grep chain exit 1 (09:08:23 cicd docker logs WARN grep; benign no-match), 1 grep exit 1 (10:38:14 lead docker compose ps, benign), 1 exit 2 (10:50:49 diagram-maker chained ls/git log; cause unverified), 1 exit 1 (11:00:07 design-reviewer grep over HTML; cause unverified), 1 exit 1 (10:52:23 code-reviewer intended mutation RED).

Checks:
- Agents over 60 calls: none in the M2 set. Two M1 fix-round agents went over: etl-developer a57dd4d0 (99 calls, 1h22m) and aef1169b (72 calls). Brief too wide for a multi-finding fix round. L-009.
- Same agent started 3+ times: cicd-engineer a25f8133 started at 09:05:13, 09:06:09 and 09:08:47 with the same agent_id, after stops at 09:06:08 and 09:08:34. The trace rows carry no `why`, so the reason is unverified. The agent's CI fixes are recorded in L-006 and the M2.2 commits (28f5627, b457dc5). Governor should read the M2.2 section.
- No status: pipeline-maintainer a266a2e2 (M3.1) is still running at trace end; output file needed before M3.1 is judged.
- Loops (same tool+args 3+ in one agent): none. The one 3x identical Read (stack.png, 1cae3d00 scratchpad) is a lead row, not an agent; the Edit runs of aef1169b (4-5 per file) are edit-and-rerun cycles.

Skill gaps for the governor (PLAN row and CLAUDE.md):
- M2.1 pipeline-tester (a6c6 and a8836): pipeline-testing never loaded; poteto-mode never loaded (both Reads failed in a6c6; a8836 never tried). Send-back candidate; the fix round did load principle-test-behavior.
- M2.2 cicd-engineer: cicd-data never loaded (only code-reviewer a5e5 loaded it); no ponytail-review on its diff. Send-back candidate.
- M3.1 pipeline-maintainer: pipeline-operations not loaded so far (run still open).
- No agent in the window loaded poteto-mode. CLAUDE.md's "Process: poteto-mode" is therefore unmet for every builder in M2-M4.1.

Lead process mistakes (from the trace and the repo):
- Pushed e3bca50..4c2 after linting only changed files; new files under docs/figures/src failed `ruff check .` (L-007, already recorded at 11:11:31).
- Ran two Neon delegates 6 minutes apart (10:39:56 M3.2, 10:45:44 M4.1) with no quota check; the M4.1 one was replaced at 10:47:37, the M3.2 one failed on quota after writing scripts/rest_oracle.py. L-010.
- Probe undercount: an early counting probe used `offsets_for_times(10:24)` and read BTC 6,632 instead of the full count; the probe now reads from offset 0 (docs/evidence/M3.2/report.md line 48). L-011.
- Lessons written from this section: L-008 to L-011 (lessons.md). Brief-template rules added to ledger/brief-template.md: repeats L-003, L-005, I-009; each new lesson also carries its brief rule.

Lead-direct fixes in window: 7932f7f (lint on figure generators), 3566b96 (drill waits for first watermark and standby TM), e3bca50 (re-check fixes), b49cc15 (oracle). 8d8f5f0 (window vertex, watermark) and 420a190-era fixes predate this window.

## M3.1 drills to M4.2

Source: `ledger/trace.jsonl` rows 1980-2629 (11:13:16 to 18:09:11 UTC, 650 rows: 627 PostToolUse, 8 PostToolUseFailure, 7 SubagentStart, 8 SubagentStop). This project's rows only. Excluded: the prior tracer's own run (af0fd8b, 23 calls, 11:13-11:16); lead sessions for other projects (DE-essentials: 1cae3d00, c1b35975, bf50a2a9, ad9d4124, 5b105c5f; llm-safe-semantic-layer: 71b7fc17).

Recovered rows: `ledger/trace.jsonl` rows 2630-2931 (302 rows, each with `recovered_from`, 18:15:07 to 22:05:15 UTC). The hook had written them to the llm-safe-semantic-layer ledger while the workspace `.claude` symlink pointed there (governance.md, "Trace gap"). The rows are included below. Only the Sol fact-check remains untraced (I-008). See the untraced list below.

| agent | model | run_id (TRACE_CONTEXT echo) | skills loaded (preloaded frontmatter + Skill calls) | outcome | calls (failed) |
|---|---|---|---|---|---|
| pipeline-maintainer a266a2e2 (M3.1 live, continues from prior section) | not in trace (Opus per prior section) | 2026-12-12-M3.1-live, NOT echoed in first Bash (11:13:19 grep, no echo) | agent-contract, pipeline-operations (preloaded); principle-prove-it-works read by cat | stopped 11:21:07 | 65 here, 75 with prior 10 (1) |
| pipeline-maintainer aaeafeaf | not in trace | 2026-12-12-M3.1-chaos | agent-contract, pipeline-operations (preloaded); Skill verification-gate, ponytail; Read poteto-mode ok 11:22:11 | stopped 13:35:22 | 66 (0) |
| pipeline-maintainer ad121bc1 | not in trace | 2026-12-12-M3.1-drills | agent-contract, pipeline-operations (preloaded); Skill verification-gate, ponytail; debugging not loaded | stopped 15:11:13 | 66 (3) |
| pipeline-maintainer a915340f | not in trace | 2026-12-12-M3.1-latency | agent-contract, pipeline-operations (preloaded); Skill verification-gate, ponytail, dataviz, debugging | stopped 16:53:45 | 59 (1) |
| data-reviewer aea8f32c | not in trace | 2026-12-12-M3.1-gate | agent-contract, ponytail-review, de-design-principles, verification-gate (preloaded); Skill pipeline-testing, data-quality | stopped 16:57:10 | 19 (0) |
| pipeline-maintainer a9b10ca6 | not in trace | 2026-12-12-M3.1-drills-A | agent-contract, pipeline-operations (preloaded); Skill verification-gate, debugging, ponytail, ponytail-review | stopped 18:03:08 | 43 (0) |
| results-capturer a2a13844 (Workflow m4-2-readme-part1) | not in trace | 2026-12-12-M4.2-readme-1 | agent-contract, results-capture (preloaded); Skill verification-gate, legit-data, official-docs-only, whiteboard, project-standards | stopped 17:08:09 | 72 (0), over 60 |
| pipeline-maintainer adf07d74 | not in trace (sonnet not recorded) | 2026-12-12-M3.1-drills-B (recovered; 18:15 to 19:49) | agent-contract, pipeline-operations (preloaded); Skill verification-gate, debugging, ponytail (pre-18:09); Skill ponytail-review 19:25 | stopped 19:49:06 (SubagentStop now present; was "no end row") | 15 pre-18:09 + 24 recovered = 39 (0); PID-wait on pid 1580010 four times, 18:15 to 19:03 (I-006 loop, below) |
| data-reviewer a65369dd | not in trace (Agent call not recorded) | 2026-12-12-M3.1-regate (recovered; 19:49 to 19:52) | agent-contract, ponytail-review, de-design-principles, verification-gate (preloaded); Skill verification-gate, pipeline-testing | stopped 19:52:09 | 16 (0) |
| pipeline-maintainer a5131e47 | not in trace | 2026-12-12-M3.1-t3 (recovered; 19:55 to 20:38) | agent-contract, pipeline-operations (preloaded); Skill verification-gate, debugging, ponytail, ponytail-review; principle-prove-it-works NOT read | stopped 20:38:59 | 29 (0); governance finding 2 (ESCALATE) |
| pipeline-maintainer a386bbf6 | not in trace | 2026-12-12-M3.1-drill-fixes (recovered; 20:39 to 21:22) | agent-contract, pipeline-operations (preloaded); Skill verification-gate, debugging, ponytail, ponytail-review; principle-prove-it-works NOT read; poteto-mode NOT read | stopped 21:22:59 | 26 (0); governance finding 2 (ESCALATE) |
| results-capturer a6274c2e (README part 2: demo, whiteboard, drills; Opus per lead Agent row) | opus (lead Agent row) | 2026-12-12-M4.2-readme-2 (recovered; echoed 21:24:05) | agent-contract, results-capture (preloaded); Skill whiteboard, verification-gate, legit-data, ponytail, ponytail-review; debugging NOT loaded despite one failure | stopped 21:44:05; `git add` of README and demo at 21:43:49 (the trace does not show the commit result) | 104 (1), OVER 60 (L-009) |
| web-fetch af2a1505 (Coinbase terms check, Sonnet per lead Agent row) | sonnet (lead Agent row) | none (no echo; no Bash) | none | ended 21:57:28 (2 WebFetch calls, no start or stop row) | 2 (0) |
| results-capturer a2bd7b46 (M4.2-fix, commit 74445cc) | sonnet (lead Agent row) | M4.2-fix (echoed 21:57:56) | agent-contract, results-capture (preloaded); Skill verification-gate, ponytail; ponytail-review NOT loaded; poteto-mode not read | stopped 22:02:11 | 34 (0); edits ledger/reviews/M4.2-factcheck-sol.md by Bash (cat >>, sed -i) |
| tracer a0c98d5c (this earlier tracer pass, run_id M4.2-trace) | haiku (frontmatter claude-haiku-5-5) | M4.2-trace (echoed 22:02:29) | run-trace, project-notebook (preloaded) | stopped 22:05:01 | 20 (0); committed ledger/agent-runs.md and lessons.md 22:04:58 |
| lead ca2d47e3 (this project) | not in trace | none (lead) | none | Workflows at 16:59:05 (m3-1-drills-continuation) and 16:59:58 (m4-2-readme-part1); recovered Workflow 19:55:15 (m3-1-drills-final) | 31 pre-18:09 + 33 recovered = 64 (0); lead, not an agent, so no budget flag |
| Sol fact-check (delegate, untraced) | not recorded | none | not recorded | dispatched by lead mcp delegate_task at 21:44:37; ledger/reviews/M4.2-factcheck-sol.md, Verdict FAIL | not recorded (I-008) |

Failed calls (this project, 5 of 8 failures in window; the other 3 are DE-essentials lead calls, excluded):
- 11:20:39 a266a2e2: `docker compose exec -T postgres psql` metric read. Cause not named in trace (unverified).
- 13:38:48 ad121bc1: `sed -i` on t5_variants.py then a python import check, which used a renamed symbol. Cause not named (unverified).
- 14:54:50 and 15:04:53 ad121bc1: identical `timeout 590 tail --pid=3893237 -f /dev/null; cat t2-rerun-verdict.txt`, two failures ten minutes apart, same arguments. Cause not named (unverified).
- 15:32:42 a915340f: chained `ruff check && pytest && git add && git commit`. Cause not named (unverified).
- 21:42:33 a6274c2e (recovered): `docker compose exec -T postgres psql ... select name, state, severity, raised_at, resolved_at from ops.alert`. Cause named in the output: `column "resolved_at" does not exist`. Next call 21:42:36 queried `select *` instead; debugging was not loaded first (uni-core).

Loops (same tool and arguments 3+ times in one agent):
- a915340f: waited on PID 551367 with `timeout 595 tail --pid=551367 -f /dev/null` six times, 15:59:41 to 16:47:46, about 10 minutes each. Five share identical text. Sends a process-wait poll loop through Bash; I-006 says wait for the notification.
- ad121bc1: the same PID-wait pattern seven times, 13:58 to 15:04. Pairs with identical args: 13:58:43 and 13:59:21 (pid 3582051); 14:20:46 and 14:22:23 (pid 3729719); 14:44:58, 14:54:50 and 15:04:53 (pid 3893237, the last two failed). Repeated waits, not edit cycles.
- aaeafeaf, a9b10ca6: two identical wait-with-tail calls each, below the threshold.
- adf07d74 (recovered): PID-wait `timeout 590 tail --pid=...` 12 times, 18:15 to 19:43, four of them on pid 1580010 (18:15, 18:25, 18:34, 18:43 and later, arguments vary by log line). Same process-wait poll as I-006 forbids. Not identical text, so not counted in the exact-repeat check.

Skipped skills (per trace; preloaded counted as loaded, L-012):
- poteto-mode (CLAUDE.md "Process: poteto-mode"): read only by aaeafeaf (11:22:11). The other five builder runs never read it.
- ponytail-review (CLAUDE.md "on your diff before handoff"): not loaded by aaeafeaf, ad121bc1, a915340f, adf07d74 (a9b10ca6 loaded it).
- debugging (uni-core: before any fix on a failure): not loaded by ad121bc1, which made the sed edit at 13:38 and had three failures.
- Recovered rows: debugging not loaded by a6274c2e (one failure, 21:42:33). principle-prove-it-works not read by a5131e47 or a386bbf6 (PLAN.md:59; governance finding 2). poteto-mode not read by a5131e47, a386bbf6, a6274c2e, a2bd7b46. ponytail-review not loaded by a2bd7b46 (its Bash edits were to a review file, not code).

Agent checks:
- Over 60 calls: results-capturer a2a13844, 72 calls in M4.2 README part 1. Brief too wide for one Workflow spawn. Repeats L-009.
- Over 60 calls (recovered): results-capturer a6274c2e, 104 calls in M4.2 README part 2 (21:24 to 21:44). Brief too wide for one spawn. Repeats L-009. The brief-template budget line exists (45 stop, 60 cap); the brief this run was spawned with is not in the trace, so whether it carried that line is unverified.
- Started 3+ times for the same reason: pipeline-maintainer drills run_ids M3.1-drills, M3.1-drills-A, M3.1-drills-B (13:35, 16:59, 18:03) for the blocked T2, T3, T4, T5, T10 drills. The trace has no `why` field; the reason is the run_id and the Workflow text. Unverified beyond that; not read from a transcript here.
- No status: adf07d74 (M3.1-drills-B) had no SubagentStop row in the pre-18:09 rows. Recovered rows give SubagentStop at 19:49:06, so it is closed. Its output is still unverified until its ledger rows are read.
- Background launch with no end: none beyond adf07d74 above.

Other notes:
- The Workflow m3-1-drills-continuation says "then Fable re-gate on the blocked items". No re-gate agent starts before 18:09. The recovered rows show a data-reviewer re-gate (a65369dd, run_id M3.1-regate, 19:49 to 19:52). STATE.md (line 51) records "No further re-gate loop (I-010)"; the trace and STATE disagree, and the re-gate output file is not read here.
- Correction to the prior section: it said every listed run echoed TRACE_CONTEXT in its first Bash. a266a2e2 did not (11:13:19 grep, no echo).
- The M3.1 gate file ledger/reviews/M3.1-gate.md is written by aea8f32c (16:53-16:57) per the trace; its content was not read here.

Untraced runs (I-008):
- Sol fact-check of the README (ledger/reviews/M4.2-factcheck-sol.md, Verdict FAIL): delegate, no agent rows. The lead's delegate_task call at 21:44:37 is traced; its result is not.
- M4.2 README build commits 719d4b2 and e113c19 (21:43-21:44): the README part 2 run a6274c2e covers this window; the trace shows its `git add` at 21:43:49 but not who ran the commit.
- M4.2-fix commit 74445cc (22:02): now traced as a2bd7b46 (M4.2-fix, echo at 21:57:56).
- Trace gap 18:09 to 22:05 is resolved: 302 recovered rows (rows 2630-2931) cover 18:15 to 22:05. The earlier "no rows after 18:09" statement was wrong. Cause: the workspace `.claude` symlink pointed at another project, so the hook wrote to that project's ledger (governance.md, "Trace gap"). Lesson L-017.
