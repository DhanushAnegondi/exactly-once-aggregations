# Where every skill and agent came from (installed 2026-12-12 by scripts/setup_agents.sh)

| What | Source | Version | Notes |
|---|---|---|---|
| core, de, design packs (skills, role agents) | github.com/DhanushAnegondi/Unishare_asc | b07240f | copied, real files |
| pstack (skills, poteto-agent, comment-sicko, harness docs) | github.com/cursor/plugins/tree/main/pstack | 0.15.51 @ c6a1d764ee9e | sparse clone of upstream; same version as the Unishare vendor snapshot |
| ponytail (6 skills) | github.com/DietrichGebert/ponytail | 4b36f09 | `npx skills add --copy`; vs the replay-engine install (14f133a) only ponytail-review changed: boundary values above and below each limit |
| stack-diagram | github.com/caru-ini/stack-diagram | 7165b89 | unchanged upstream; kept Unishare `references/render-quality.md`. Never run `share.py submit` (public upload) |
| diagram-design | github.com/cathrynlavery/diagram-design | 65ed610 | new upstream commit adds a problem-investigation pattern + its verifier; no new network calls (diffed) |
| agent-browser skill + CLI 0.45.0 | github.com/vercel-labs/agent-browser | 8e9f220 | skill unchanged; CLI in tools/browser (npm), Chrome for Testing 159 |
| nvidia-ontology-* (3 skills) | github.com/NVIDIA/auto-ontology | 7070611 | skills only; the server needs an NVIDIA key and is not on this project's path |
| mattpocock engineering (6) | github.com/mattpocock/skills | 26fa27a | diagnosing-bugs, codebase-design, domain-modeling, research, improve-codebase-architecture, grill-with-docs |
| governor, tracer agents; trace hook | this repo | - | `.claude/agents/`, `.claude/hooks/trace.py` logs every tool call to `ledger/trace.jsonl` |

Telemetry: every `npx skills` call ran with `DISABLE_TELEMETRY=1`. Upstream HEADs checked with `git ls-remote` before install.
