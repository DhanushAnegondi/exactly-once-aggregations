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
- 2026-12-12 M1.4 CLOSED: Neon SHIP (ledger/reviews/M1.4-neon.md). Its later findings fixed by lead (8d8f5f0): obskit
  window vertex is named `TumblingEventTimeWindows ...` and `/watermarks` returns `currentInputWatermark` only, so live
  watermark lag was always None (now 18.3 s on job 9ed54f74); `late_dropped` removed (PyFlink counts it only without a
  late side output); design.md topic rows say no key, retention -1. M1 CLOSED.
- Live run since 10:33 UTC (job 9ed54f74, ingest/serve/watch): ingest REST-filled a ~2 h outage (79k trades, BTC
  54,753 in 20 s); 63,045 landed in `trades_late` (end offset 63,048 incl. 3 txn markers) as design s5 predicts (outage > 10 min lateness). Served rows for
  08:23-10:33 are therefore short until the Spark correction runs: M3.1 evidence for "stream = batch after correction".
- Running: workflow wpqgpv8e5 (M2.1 chaos harness, M4.1 figures).
- 2026-12-12 ~10:50 UTC Neon (Antigravity) out of quota (resets in ~12.5 h). M4.1 design review moved to design-reviewer
  on Sonnet (PLAN fallback, wf_2aa72d0b-594). M3.2 oracle was started on Neon earlier; if it fails on quota it moves
  to fact-checker on Opus (critical: it is the independent correctness proof).
- M2.1 harness merged (9f3a47b), review SHIP WITH FIXES (ledger/reviews/M2.1-review.md); fix round + re-check running
  (wf_3ba4b9f8-d9c). M4.1 figures merged (e9c299a); D-008, D-009 recorded.
- 2026-12-12 10:56 UTC M3.2 Neon run failed on quota after writing scripts/rest_oracle.py (no streamagg imports) and one
  run 10:25-10:30 (27 rows, 0 diffs). Moved to fact-checker on Opus (audit + finish + hand-check + negative control
  09:00-10:20 which must show diffs) then data-reviewer on Opus to refute (wf_1b46dc6d-8dc).
- 2026-12-12 11:15 UTC M3.2 CLOSED: independent REST oracle (Neon wrote it, Opus fact-check + refute, lead fixed 4
  defects test-first). 10:34-10:55: 121/121 rows equal, 0 gaps, all 13,173 trades src=ws (no shared data path).
  Negative control 09:00-10:20 exit 1 (372 only in REST: the outage trades in trades_late, corrected in M3.1).
  docs/evidence/M3.2/report.md. M4.1 CLOSED after re-check fixes (e3bca50).
- 2026-12-12 ~17:00 UTC M3.1 run (wf_3ec95096-105): live correction PASS (545 windows restated, 0 bug kinds, dry rerun
  0 diffs, REST oracle 931/931 over 08:24-11:05, apply rerun no-op); chaos x20 PASS (0 dup/0 missing, Spark 228=228);
  T6-T9 PASS; latency curve 5/10/30/60 s (60 s fails the SLO as predicted); T1 PASS. Fable gate BLOCK: T2 FAIL
  (harness, fixed), T3-T5 not run (call budget), T10 exit 0. Lead fixed T10 (serve exits 69 on a held lock) and the
  design/cutoff wording; drills continuation + re-gate next. Live pipeline restored (job 128d12d1, 30 s).
- 2026-12-12 ~20:00 UTC M3.1 drills continuation: T10 PASS (exit 69), T4 1200/300 PASS (day boundary untested), T5
  drill PASS, T5 variants seen but script crashed, T2 3/4 (zombie self-cancelled, no fencing log), T3 void x2. Re-gate
  BLOCK on T2/T3. Lead: real-broker tests for fencing and txn-timeout abort (0140493, mutant-checked), rulings D-010
  (T2 criterion) and D-011 (T3 trigger; commit-window loss case covered by the broker test). Final drill fixes
  running (wf_0c07d331-c01): T3 with the LSO-gap trigger, T2 verdict per D-010, t5_variants rerun, apply exit code.
  No further re-gate loop (I-010): the final governor gate (Fable) audits M3.1 with the rest.
- 2026-12-12 ~21:45 UTC M3.1 drills all PASS (T3 60000/900000 with a pending txn caught, T2 per D-010 by self-cancel,
  T5 variants, T4, T10); chaos reset --no-deps (41d7f8d). CI green on 6cc05eb (run 49019072452, incl. the real-broker
  Kafka tests). M4.2 README complete (719d4b2): demo 10 min 38 s exit 0, whiteboard, unit 180, integration 64.
  Next: README fact-check, tracer final, governor final gate (Fable).
- 2026-12-12 ~22:40 UTC DONE. README fact-check (Sol) FAIL, 11 findings applied (74445cc). Tracer pass (79aa962) plus
  302 trace rows recovered from llm-safe-semantic-layer after the workspace .claude symlink moved at 18:09 (L-017).
  Final governor gate (Fable): narrow SEND-BACK (M1.2 unreviewed, T2 epoch wording, records), all fixed (6ab4324);
  verdict ACCEPT-WITH-LIMITS. Open for the user: Coinbase market-data terms vs the public repo (unverified, 403).
  Open findings R4, R7, R8, R9, T4 day boundary, T11/T13 not run, ops.metric growth (M1.2 note 1).
- 2026-12-12 ~23:55 UTC Final polish: ruff format at 120 cols + CI format check (22d63d8); figure labels fixed and
  re-rendered (562b6be); README clarity pass 740 -> 601 lines, 0 numbers dropped (1652f7c); Sonnet re-check FAIL on 4
  lost qualifiers, all fixed. CI green on 1652f7c (run 49036542938).
