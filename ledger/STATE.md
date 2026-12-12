# STATE
- 2026-12-12 M0.1 done: project created, skills/agents installed from upstream (.claude/SOURCES.md), trace hook
  live (workspace .claude -> this project), repo github.com/DhanushAnegondi/exactly-once-aggregations created
  (user token; session token gets CreateRepository denied, same as replay-engine).
- Data source chosen: Coinbase Exchange public websocket `matches` + `heartbeat` (public-apis: "Coinbase Pro"),
  probed live; REST `/products/{id}/trades` as the oracle. Next: M0.2 source cards, M0.3 design.
- 2026-12-12 M0.2 cards (5, fact-check 48 confirmed / 0 wrong / 2 unverifiable, ledger/reviews/M0.2-fact-check.md),
  M0.3 design + interfaces (97a1d38). Rulings D-001..D-007 (ledger/decisions.md). Review: Neon running; Sol hit its
  usage limit -> PLAN fallback, data-reviewer on Opus. M1.1 (data-engineer, Sonnet) running in parallel.
- 2026-12-12 M0.3 CLOSED: Neon BLOCK + Opus BLOCK -> rulings (all accepted) -> revision ac0a4c5 -> Neon re-gate SHIP WITH
  FIXES -> 3 doc fixes by lead (pending_max_id, diff scope, intra-batch conflicts). Merge checks for M1.3/M1.5/M1.8.
- M1.1 CLOSED: code-review SHIP WITH FIXES, all fixed by lead (c67b3ce) incl. lead-found Kafka log dir bug (L-001).
- M1 build workflow running: foundation (M1.2 DDL+fixtures, trade.py), then M1.3-M1.8 in worktrees with reviewers.
- 2026-12-12 M1 built (14 agents) and merged; reviews: M1.3/1.5/1.6/1.7 SHIP WITH FIXES, M1.4 and M1.8 BLOCK. Lead merge
  fixes (template DB per test, broker timestamps, 127.0.0.1, trades archive retention). Suites: unit 95, integration 57.
  FIRST PUSH: origin/main (user token; session token 403 on push to this repo).
- Running: M1 fix round (M1.4 Opus, M1.8, obskit wiring), tracer M0-M1 (Haiku), M2.2 CI (cicd-engineer, worktree).
- 2026-12-12 M2.2 CLOSED: CI green on GitHub, runs 48956411504 and 48956617768 (x2): 95 unit, 57 integration on
  postgres:17.12 + apache/kafka:4.4.0 services. Two real CI bugs fixed on the way (L-006 YAML float; obskit TV2
  marker race b457dc5). Review SHIP WITH FIXES, fixed. PLAN result 8 MET (pending later suites).
