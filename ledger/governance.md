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
