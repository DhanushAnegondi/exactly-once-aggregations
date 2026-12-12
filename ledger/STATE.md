# STATE
- 2026-12-12 M0.1 done: project created, skills/agents installed from upstream (.claude/SOURCES.md), trace hook
  live (workspace .claude -> this project), repo github.com/DhanushAnegondi/exactly-once-aggregations created
  (user token; session token gets CreateRepository denied, same as replay-engine).
- Data source chosen: Coinbase Exchange public websocket `matches` + `heartbeat` (public-apis: "Coinbase Pro"),
  probed live; REST `/products/{id}/trades` as the oracle. Next: M0.2 source cards, M0.3 design.
