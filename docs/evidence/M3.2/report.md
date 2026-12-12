# M3.2 Independent oracle: Coinbase REST vs `serve.agg_1m`

**Result: 121 of 121 served minute rows (10:34 to 10:55 UTC, 6 products, 13,173 trades) equal an independent
recompute from the Coinbase REST API, column for column. 0 rows only in REST, 0 only in serve, 0 differing, 0 gaps.**

## What is compared
- **Stream side:** Coinbase websocket `matches` -> ingest -> Kafka `trades` -> PyFlink 1-minute windows -> Kafka
  `agg_1m` (2PC) -> serve -> `serve.agg_1m`.
- **Oracle side:** `scripts/rest_oracle.py` pages `GET /products/{id}/trades` (cursor `after` = trade_id), keeps
  trades with `start <= time < end`, buckets them by UTC minute and computes `trade_count`, `volume`, `notional`,
  open/close (lowest/highest trade_id), high, low, first/last trade_id in Python `Decimal`. All 9 columns are
  compared as numbers.
- **Independence:**
  - Neon (Gemini) wrote the oracle from `docs/sources/coinbase.md` and `docs/interfaces.md` only. It imports
    stdlib, httpx and psycopg, nothing from `streamagg`.
  - Every trade in the range reached the pipeline over the websocket, not the REST refill (`src='ws'` on all 13,173
    records, below). The two sides share no data path.

## Finality
Flink window watermark when the run started: `1797073523143` = 11:05:23 UTC (`finality.txt`). The run ends at
10:55, which is the watermark minus 10 min allowed lateness, floored to the minute. No window in range can still
re-fire.

## Runs
| Range (UTC) | Command | Exit | REST rows | serve rows | Diffs | Gaps | File |
|---|---|---|---|---|---|---|---|
| 10:34-10:55 | `uv run python scripts/rest_oracle.py --start 2026-12-12T10:34:00Z --end 2026-12-12T10:55:00Z` | 0 | 121 | 121 | 0 | 0 | `run-1034-1055Z.txt` |
| 09:00-10:20, negative control | `... --start 2026-12-12T09:00:00Z --end 2026-12-12T10:20:00Z` | 1 | 460 | 88 | 372 only in REST | 0 | `run-0900-1020Z-negative-control.txt` |

Per product, 10:34-10:55: BTC 21 rows (10,165 trades), ETH 21 (1,126), SOL 21 (835), XRP 21 (557), LTC 21 (457),
DOGE 16 (33; DOGE has empty minutes).

**Negative control.** Ingest was down from about 08:23 to 10:33 and refilled the gap from REST on restart. Fills ran
one product at a time. Once the first products had filled, the window watermark moved past 10:23, so most later
fills arrived more than 10 min late and went to `trades_late` (63,045 records; end offset 63,048 incl. 3 transaction markers). Serve is therefore short there until
the Spark correction runs (M3.1). The oracle must see that, and it does: exit 1, 372 minutes only in REST.

ETH (filled first, at 10:33:05) still matches 80/80, because its fill landed before the watermark moved; XRP (10:33:07) matches 8/80. The watermark explanation is inferred from the fill log and these per-product results. The
negative control exercises the "only in REST" path. The "differing values" path was exercised by a live mutant
(`ledger/reviews/M3.2-refute.md`, attack 3: 0.5 s bucket shift gave 9 differing rows, exit 1) and by 4 of 4
comparator mutants (`ledger/reviews/M3.2-fact-check.md`).

## Source of every trade in range
`uv run python scripts/kafka_src_count.py 2026-12-12T10:34:00 2026-12-12T10:55:00` reads `trades`
read_committed from offset 0 (`src-1034-1055Z.txt`). Every record in range is `src='ws'`. Per product, the count
and trade-id span equal the REST oracle's exactly (BTC 10,165 ids 1183498455..1183508619), with no repeated id.

An earlier version of this probe seeked with `offsets_for_times(10:24)` and undercounted BTC (6,632). Record
timestamps are event times, and the REST refill wrote older events after newer ones, so the seek skipped records.
The probe now reads from offset 0.

## Hand-check (DOGE-USD 10:43 UTC)
Raw REST trades 176634789..176634792:
- **volume:** 23.1 + 2155.0 + 10386.1 + 763.5 = **13327.7**
- **notional:** 23.1 x 0.04764 + 2155.0 x 0.04764 + 10386.1 x 0.04766 + 763.5 x 0.04766
  = 1.100484 + 102.6642 + 495.001526 + 36.38841 = **635.15462**
- **OHLC:** 0.04764 / 0.04766 / 0.04764 / 0.04766

By hand, oracle and serve agree (`ledger/reviews/M3.2-fact-check.md`). The lead re-did the products and the sum.

## Oracle defects found in review and fixed (lead, tests first)
| Defect (review) | Fix | Test |
|---|---|---|
| A contiguity gap did not fail the exit code | gaps added to the failure condition | live runs |
| An empty page or a stuck cursor before `start` ended the fetch silently | raises `short fetch` | `test_fetch_raises_*` (2) |
| Gaps at the range edges were not checked | the trades just before and after the range must be adjacent | `test_contiguity_*` (3) |
| Hard-coded `.env` path; a `.env` in the cwd overrode it | only the repo `.env` | - |
| Module docstring | removed | - |

RED 4 failed, 1 passed; GREEN 5 passed (`tests/unit/test_rest_oracle.py`).

Neon's first run (10:25-10:30, 27/27) is not kept as evidence. That range is inside the outage, so its serve rows
came from the REST refill, and the run compared REST with REST.

## Limits
- 21 minutes x 6 products. A longer window comes in M3.1 (stream = batch after correction, over a full capture).
- The oracle covers minutes the pipeline serves now. It says nothing about restarts. Chaos and drills are M3.1.

Reviews: `ledger/reviews/M3.2-fact-check.md` (fact-checker, Opus) and `ledger/reviews/M3.2-refute.md`
(data-reviewer, Opus). Neon wrote the oracle; it ran out of quota before review.
