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
to that project's `ledger/trace.jsonl`. The lead copied those 301 rows back here, each tagged `recovered_from`. The
symlink was left as found. Tracer flag "trace stops at 18:09" (agent-runs.md, M3.1 drills to M4.2) is resolved by this.
