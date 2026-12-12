# Governance ledger

| Date | Milestone | Agent | Verdict | Violations | Evidence command |
|---|---|---|---|---|---|

## Skill-compliance findings, M2-M4.1 (lead check of the tracer pass, 2026-12-12)
| Run | Finding | Verified how | Ruling |
|---|---|---|---|
| pipeline-tester a6c6 / a8836 (M2.1) | tracer: no `pipeline-testing` | `.claude/agents/uni-de/pipeline-tester.md` frontmatter preloads agent-contract, pipeline-testing, verification-gate | false positive |
| pipeline-tester a6c6 (M2.1) | `poteto-mode` read only `head -60` | trace input of the Read | partial load; noted, work reviewed (SHIP WITH FIXES, fixed) |
| cicd-engineer a25f (M2.2) | tracer: no `cicd-data` | frontmatter preloads agent-contract, cicd-data | false positive |
| cicd-engineer a25f (M2.2) | no `ponytail-review`, no `poteto-mode` | trace: only `skill=ponytail` | real skip; not sent back: code-reviewer reviewed the diff, CI green x4. Final gate weighs it |
| all builders | `poteto-mode` rarely loaded | trace | brief template now names the Read path (L-008) |

## Recorded deviations (lead)
| Date | Milestone | Deviation | Reason |
|---|---|---|---|
| 2026-12-12 | M3.2 | Neon run ended on quota; fact-check and refute on Opus, oracle defects fixed by lead | PLAN fallback; oracle is the independent correctness proof (critical) |
| 2026-12-12 | M4.1 | design review on Sonnet, not Neon | Neon quota; PLAN fallback |
| 2026-12-12 | M3.1 | serve T10 exit code and design --cutoff wording fixed by lead, not the M1 owner | small gate findings; lead fixes small findings itself |
| 2026-12-12 | M4.2 | README parts 1 and 2 on Opus, not Sonnet | the user criticised the previous project's README; quality over cost |
| 2026-12-12 | M3.1 | no third data-reviewer re-gate after the final drill runs (T2, T3, T5 variants) | I-010: the final governor gate (Fable) audits them with everything else |

## Trace gap 18:09 to 22:05 UTC (recovered)
At 18:09 the workspace `.claude` symlink (`/home/user/Downloads/Vertical/.claude`) was repointed to
`llm-safe-semantic-layer/.claude` outside this project, so the trace hook wrote this session's rows (session `ca2d47e3`)
to that project's `ledger/trace.jsonl`. The lead copied those 302 rows back here, each tagged `recovered_from`. The
symlink was left as found. Tracer flag "trace stops at 18:09" (agent-runs.md, M3.1 drills to M4.2) is resolved by this.

## Final gate (governor, Fable, run FINAL-gate, 2026-12-12, at 97a5012)

Verdict: **SEND-BACK**, narrow. The technical proof is accepted with limits; three records are not closed (findings 1, 3, 4).
After those three fixes the verdict is ACCEPT-WITH-LIMITS with no further gate run.

| Date | Milestone | Agent | Verdict | Violations | Evidence command |
|---|---|---|---|---|---|
| 2026-12-12 | Gate (whole project) | governor | SEND-BACK (narrow) | M1.2 reviewer never ran; T2 epoch item reads the wrong ids; unrecorded deviations and stale agent-runs.md; `principle-prove-it-works` skipped twice by pipeline-maintainer (ESCALATE) | `uv run ruff check . && uv run pytest tests/unit -q` -> exit 0, 180 passed in 1.48 s |

Accepted (re-derived here from committed evidence, read-only):
- Chaos x20: 20 kills (7/7/6), 28,332 rows, 228 windows, 0 on every diff kind, Spark 228 = 228 (docs/evidence/M3.1/chaos/chaos-x20-summary.txt:1-7; chaos-x20-seed1.jsonl, 20 lines; chaos-x20-agg-fold.txt, two negative controls exit 1).
- Live correction: 545 diffs = 541 `missing_in_stream` + 4 `stream_behind` (live/spark-dry1.txt), 878 = 878 and 0 diffs after (live/spark-dry2.txt), apply rerun `applied=False` (live/spark-apply2.txt), 63,045 late (live/trades-late-count.txt:1-2).
- Oracle: 931 = 931 (live/rest-oracle-0824-1105Z.txt, SUMMARY), 121 = 121 (M3.2/run-1034-1055Z.txt), control 460/88/372 then 460 = 460; 13,173 `ws` trades (M3.2/src-1034-1055Z.txt).
- Freshness p99 41.5 s, p50 11.3 s, 228 windows, 0 at or over 45 s (live/snapshot-before.txt:66-68); recomputed from serve-agg_1m-before.csv: n 234, p99 41.6. Latency curve recomputed from raw-*.csv: 16.85, 20.99, 30.81, 61.26 s, 81 rows and 14 windows each.
- Also matched: 79,335 REST trades, 121,369 end-offset total, T6 12,671 / 5,126, checkpoints 94 / 1 / p50 70 / p99 4,261, demo 52.5 s and 60 = 60, recovery ranges. No README number checked (22) failed.
- M3.1 final drills, gated here (I-010): T2 PASS per D-010 (drills/t2-r3-verdict.txt:2-3,6-10, raw logs/M3.1-drills/t2-r3.log), T3 60000 and 900000 PASS per D-011 (t3-open-60000-verdict.txt:1,3; t3-open-900000-verdict.txt:1,3), T4 1200 and 300 PASS (t4-1200-verdict.txt:4-12, t4-300-verdict.txt:4-6, raw logs/M3.1-drills-B/t4-*.log), T5 PASS (t5-drill-verdict.txt:2-3), T5 variants PASS (t5-variants-r5-verdict.txt:2-8), T10 exit 69 (t10-rerun.txt:5,8-9). Each harness fix has RED then GREEN (t3-open-txn-red.txt 4 failed, r3-r5-r6-red.txt 7 failed).
- Open findings R4, R7, R8, R9, T4 day boundary, T11 and T13 are disclosed (README.md:57-58, 588-603, 620).
- Private files: `git ls-files | grep -E 'spec/de-05|style/ref|\.env$'` is empty; the same search over `git log --all --name-only` gives 0; no token pattern in tracked files.

Findings
1. SEND-BACK. M1.2 (DDL) has no reviewer verdict. PLAN.md:50 names `data-reviewer`; ledger/reviews/ holds no M1.2 file and the trace has no data-reviewer run for it (data-reviewer runs: M0.3, M1.7, M1.4, M3.2, M3.1 gate, re-gate). Not recorded as a deviation. Fix: one `data-reviewer` run on sql/001_init.sql, verdict filed as ledger/reviews/M1.2-review.md. Owner: lead spawns `data-reviewer`.
2. ESCALATE. `principle-prove-it-works` (PLAN.md:59) was not read by the two runs that produced the final T3, T2 and T5 variants results: pipeline-maintainer a5131e47 (trace rows 2682-2713) and a386bbf6 (rows 2714-2741). Same agent, same skip, twice. Not sent back for a rerun, because this gate checked their output itself. Fix: the brief names the Read path. Owner: lead.
3. SEND-BACK. T2's epoch item does not observe the running job's producers. `txn_epochs` takes the five highest id suffixes on the broker (scripts/drill.py:122-127). The T3 runs on the same harness caught the live id `streamagg-agg1m-0-4` while the newest id was `-0-240` (t3-open-900000-verdict.txt:3,6), and T2 described `-0-238` to `-0-242` (t2-r3-verdict.txt:2). The +1 on those ids is therefore not evidence of fencing the zombie (cause of the +1 not read). T2 still passes D-010 on the self-cancel log and 0 diffs. README.md:317 and 598-600 say "unverified"; they must say the ids checked were not the job's live producers. Owner: `results-capturer` (README), no drill rerun.
4. SEND-BACK. Records. (a) ledger/agent-runs.md:131,174-178 still says no rows exist after 18:09; five recovered runs have no row (a65369dd, a5131e47, a386bbf6, a6274c2e, a2bd7b46), and a6274c2e made 104 calls, over the 60 limit. Owner: `tracer`. (b) Deviations missing from this file: M0.3 Sol replaced by Opus; M4.2 reviewer was Sol, which PLAN.md:65 does not list as a fallback, verdict FAIL, no re-check after the fix; the lead wrote tests/integration/test_kafka_semantics.py and changed design.md rows T2 and T3 (trace rows 2675, 2679) and edited a chaos test's expected order with sed (row 2744, commit 41d7f8d), none reviewed. Owner: lead. (c) The trace holds 302 `recovered_from` rows; line 27 above says 301.
5. Limit. T3's two final runs have no raw log in logs/ (output went to the session scratchpad); the verdict files are transcriptions, corroborated by trace rows 2682-2713. The 60000 sink timeout was configured, not read from the broker. Expiry is inferred, as README.md:54-56 says.
6. Limit. D-010 and D-011 changed two design criteria after failed or void runs, ruled by the lead, not the design owner. Both are recorded (ledger/decisions.md:14-15), in design.md:227-228 and README.md:18-22, and backed by the real-broker tests; the two mutants are one prose line with no saved RED (drills/kafka-semantics.txt:6), observable only in trace row 19:54:06.
7. Open, user decision. The Sol fact-check ranked Coinbase market-data redistribution a publication blocker (ledger/reviews/M4.2-factcheck-sol.md, finding 1). The fix was disclosure in Credits (README.md:698-705), terms unverified, and the repository has been pushed. No agent can accept this risk.
8. Unverified here. CI run 49019072452 on 6cc05eb was not fetched by this gate. No CI result is recorded for b4650c8, f3ce47a or 41d7f8d; `main` is 2 commits ahead of origin. README.md:62-68 states this.
9. Minor. No handoff file for M3.1, M3.2 or M4.2 (ledger/handoffs/ has M1, M2.1, M4.1). README.md:661 says lessons L-001 to L-014; lessons.md has L-015 and L-016. Image alt text at README.md:140, 203, 214 keeps wording the Sol review corrected in the body.

### Final gate resolution (lead, 2026-12-12)
- Finding 1: M1.2 reviewed by `data-reviewer` (Sonnet, fallback for Neon): PASS WITH NOTES, 0 blocking, 8 later
  ([M1.2-review.md](reviews/M1.2-review.md)). Recorded as a single-vendor fallback review.
- Finding 3: README T2 row, opening paragraph and Limits R4 bullet reworded: the harness read the five highest-numbered
  agg sink ids, not the running job's producers (`scripts/drill.py` `txn_epochs`; `t3-open-900000-verdict.txt:3,6`).
- Finding 4: tracer updated `agent-runs.md` with the recovered runs (302 rows) and added L-017. Deviations not recorded
  before, now recorded:
  - M0.3: Sol hit its limit; the second design review ran as `data-reviewer` on Opus beside Neon.
  - M4.2: the fact-check ran on Sol (Neon out of quota); FAIL, 11 findings, all applied by `results-capturer`
    (74445cc), not re-checked by a reviewer.
  - The lead edited without a separate review: `tests/integration/test_kafka_semantics.py` (mutant-checked, both
    killed), the `docs/design.md` T2 and T3 rows (D-010, D-011), and `tests/unit/test_chaos.py` (RED then GREEN).
- Finding 2 (escalated, not rerun): the final `pipeline-maintainer` drill runs did not load `principle-prove-it-works`;
  their output was gated directly. Recorded as a skill-compliance deviation (I-009 repeat).
- Open, user decision: Coinbase market-data terms (Sol ranks redistribution a publication blocker). The repo is public
  and tracks a few real trade records and derived aggregates; the README Credits disclose this. Terms page returns 403
  to automated fetch, so the terms are unverified by this project.
- Verdict after fixes, per the governor's condition: ACCEPT-WITH-LIMITS.
