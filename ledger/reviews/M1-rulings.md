# M1 lead rulings, 2026-12-12

Verdicts: M1.3 SHIP WITH FIXES, M1.4 BLOCK, M1.5 SHIP WITH FIXES, M1.6 SHIP WITH FIXES, M1.7 SHIP WITH FIXES, M1.8 BLOCK.
Lead integration fixes on merge (all branches merged, 95 unit + 57 integration green, pushed): per-test databases cloned from a
migrated template (order-dependent pollution in test_schema), .env found above a worktree, broker advertises 127.0.0.1
(M1.3: 7 s IPv6 stall), broker accepts old event-time timestamps (M1.6: INVALID_TIMESTAMP on replay), trades retention -1.

| Finding | Ruling |
|---|---|
| M1.4 #1 checkpoint->commit kill window | MOVED to drill T3 (M3.1), which exists for exactly this; the fix round makes the gate wait for COMPLETED. |
| M1.4 #2 gates 2, 3 never red | ACCEPT: lateness 0 -> gate 3 red; restore without checkpoint -> gate 2 red; evidence saved. |
| M1.4 #3 no record key | ACCEPT as contract change: agg_1m and trades_late carry no key (interfaces.md updated). |
| M1.4 #4 + #6 commit not seen 60 s after COMPLETED | ACCEPT: poll checkpoint status to COMPLETED; root-cause the run or show it was the unawaited trigger. |
| M1.4 #5 + problem b, poison record + ~50 MB leak per restart | ACCEPT: fail fast stays (a timestamp mismatch is an ingest bug), but TM memory must survive >= 25 failovers (chaos needs 20). Prove with repeated failovers, TM not OOM. |
| M1.4 #7 test cleanup deleted other topics | ACCEPT: delete only topics the fixture created. |
| M1.8 #1-#3 gate never opens, untested, --cutoff skips serve check | ACCEPT all: match the window vertex by a recorded real REST response; test gate success and not-caught-up; --cutoff skips only the watermark check. |
| M1.8 #5 duplicates dropped silently | ACCEPT stricter than the fix: design says assert 0, so any duplicate (product_id, trade_id) refuses the run (exit non-zero) and is reported. |
| M1.8 #6 log start stand-in | ACCEPT: real beginning offsets. |
| M1.8 #7 spark Dockerfile scope | ACCEPT the spark image (Python 3.10) as built; spark_oracle stays 3.10-safe (ruff per-file ignore). |
| M1.7 #2 recon_counts depends on M1.8 | M1.8 fix keeps recon_run.corrected/bugs equal to diff-kind counts (test it). |
| M1.6 #1 nobody calls gap/heartbeat/version-conflict alerts | ACCEPT: wiring task (python-agent): ingest reports gaps + heartbeat age via obskit, serve's version conflicts and dqkit violations reach obskit; watch tick reads them. |
| M1.6 #2 _state before insert | ACCEPT in the wiring task. M1.6 #3 at-most-once webhook: ACCEPT as documented behaviour. |
| M1.5 #1 poison record stops serve | ACCEPT as deliberate stop (agg_1m is written only by our job); runbook note. #2 correction vs live serve: correction runs only when serve is caught up (design s7); conflict metric may count during a correction - documented. #3 real SIGKILL: chaos drill (M3.1). |
| M1.3 #1-#4, #6 capture/replay robustness | DEFER to M2.1 harness: replay runs on an empty stack (recreate trades), refuses with a running ingest; capture is written per committed chunk. #7 long fill in memory: `shortcut:` comment with the bound. |
