from __future__ import annotations

import argparse
import itertools
import os
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, getcontext
from pathlib import Path

import httpx
import psycopg

getcontext().prec = 50

DEFAULT_PRODUCTS = ("BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "LTC-USD")
DEFAULT_REST_URL = "https://api.exchange.coinbase.com"
USER_AGENT = "Mozilla/5.0 (compatible; streamagg-rest-oracle/1.0)"
MIN_REQUEST_INTERVAL_S = 0.35  # <= 3 req/s to share public IP limit with live ingest
BOUNDARY_CUSHION = timedelta(seconds=10)
COMPARE_FIELDS = (
    "trade_count",
    "volume",
    "notional",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "first_trade_id",
    "last_trade_id",
)


@dataclass(frozen=True)
class Trade:
    trade_id: int
    time: datetime
    price: Decimal
    size: Decimal


@dataclass(frozen=True)
class AggRow:
    product_id: str
    window_start: datetime
    trade_count: int
    volume: Decimal
    notional: Decimal
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    first_trade_id: int
    last_trade_id: int


def parse_utc(value: str) -> datetime:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError(f"timestamp must include timezone: {value}")
    return dt.astimezone(UTC)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_pg_env() -> dict[str, str]:
    env: dict[str, str] = {}
    candidates = [Path(__file__).resolve().parent.parent / ".env"]
    for path in candidates:
        if not path.is_file():
            continue
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            env[key.strip()] = val.strip().strip('"').strip("'")
    for key in ("PG_DSN", "PG_PORT", "PGPASSWORD"):
        if key in os.environ:
            env[key] = os.environ[key]
    return env


def get_with_retry(
    client: httpx.Client,
    url: str,
    params: dict[str, str | int],
    next_allowed: list[float],
    max_attempts: int = 6,
) -> httpx.Response:
    for attempt in range(max_attempts):
        wait = next_allowed[0] - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        next_allowed[0] = time.monotonic() + MIN_REQUEST_INTERVAL_S
        try:
            resp = client.get(url, params=params)
        except httpx.TransportError:
            if attempt == max_attempts - 1:
                raise
            time.sleep(min(1.0 * (2**attempt), 16.0))
            continue

        if resp.status_code == 200:
            return resp
        if resp.status_code == 429 or resp.status_code >= 500:
            if attempt == max_attempts - 1:
                resp.raise_for_status()
            delay = min(1.0 * (2**attempt), 16.0)
            retry_after = resp.headers.get("retry-after")
            if retry_after:
                try:
                    delay = min(max(float(retry_after), 0.0), 60.0)
                except ValueError:
                    pass
            time.sleep(delay)
            continue
        resp.raise_for_status()
    raise RuntimeError(f"exhausted retries for {url}")


def fetch_product_trades(
    client: httpx.Client,
    base_url: str,
    product_id: str,
    start: datetime,
    end: datetime,
    next_allowed: list[float],
) -> tuple[list[Trade], list[str], int]:
    url = f"{base_url.rstrip('/')}/products/{product_id}/trades"
    cursor: str | None = None
    pages = 0
    fetched: dict[int, Trade] = {}
    stop_before = start - BOUNDARY_CUSHION

    while True:
        params: dict[str, str | int] = {"limit": 1000}
        if cursor is not None:
            params["after"] = cursor
        resp = get_with_retry(client, url, params, next_allowed)
        page = resp.json()
        if not isinstance(page, list):
            raise TypeError(f"expected JSON list from {url}, got {type(page).__name__}")
        pages += 1
        if not page:
            raise RuntimeError(f"{product_id}: short fetch, REST ran out before {start.isoformat()}")

        oldest_ts: datetime | None = None
        min_tid: int | None = None
        for raw in page:
            if not isinstance(raw["price"], str) or not isinstance(raw["size"], str):
                raise TypeError(f"expected decimal strings from REST, got: {raw}")
            tid = int(raw["trade_id"])
            ts = parse_utc(raw["time"])
            trade = Trade(
                trade_id=tid,
                time=ts,
                price=Decimal(raw["price"]),
                size=Decimal(raw["size"]),
            )
            fetched[tid] = trade
            if oldest_ts is None or ts < oldest_ts:
                oldest_ts = ts
            if min_tid is None or tid < min_tid:
                min_tid = tid

        if oldest_ts is not None and oldest_ts < stop_before:
            break

        next_cursor = resp.headers.get("cb-after") or str(min_tid)
        if next_cursor == cursor:
            raise RuntimeError(f"{product_id}: short fetch, cursor stuck at {cursor} before {start.isoformat()}")
        cursor = next_cursor

    kept = sorted(
        (t for t in fetched.values() if start <= t.time < end),
        key=lambda t: t.trade_id,
    )
    gaps = check_contiguity(product_id, kept, fetched)
    return kept, gaps, pages


def check_contiguity(
    product_id: str,
    kept: list[Trade],
    fetched: dict[int, Trade],
) -> list[str]:
    gaps: list[str] = []
    if kept:
        before = max((tid for tid in fetched if tid < kept[0].trade_id), default=None)
        after = min((tid for tid in fetched if tid > kept[-1].trade_id), default=None)
        if before is not None and before != kept[0].trade_id - 1:
            gaps.append(f"{product_id}: REST missing trade_id(s) between {before} and {kept[0].trade_id} at range start")
        if after is not None and after != kept[-1].trade_id + 1:
            gaps.append(f"{product_id}: REST missing trade_id(s) between {kept[-1].trade_id} and {after} at range end")
    for prev, curr in itertools.pairwise(kept):
        if curr.trade_id == prev.trade_id + 1:
            continue
        span = curr.trade_id - prev.trade_id - 1
        outside = sorted(tid for tid in fetched if prev.trade_id < tid < curr.trade_id)
        if len(outside) < span:
            missing_cnt = span - len(outside)
            gaps.append(
                f"{product_id}: REST missing {missing_cnt} trade_id(s) "
                f"between {prev.trade_id} and {curr.trade_id}"
            )
        else:
            desc = ", ".join(f"{tid}@{fetched[tid].time.isoformat()}" for tid in outside)
            gaps.append(
                f"{product_id}: trade_id gap in filtered window between "
                f"{prev.trade_id} and {curr.trade_id} (present outside range: {desc})"
            )
    return gaps


def aggregate_trades(product_id: str, trades: list[Trade]) -> dict[tuple[str, datetime], AggRow]:
    buckets: dict[datetime, list[Trade]] = {}
    for trade in trades:
        minute = trade.time.replace(second=0, microsecond=0)
        buckets.setdefault(minute, []).append(trade)

    rows: dict[tuple[str, datetime], AggRow] = {}
    for minute, group in sorted(buckets.items()):
        ordered = sorted(group, key=lambda t: t.trade_id)
        volume = sum((t.size for t in ordered), Decimal(0))
        notional = sum((t.price * t.size for t in ordered), Decimal(0))
        rows[(product_id, minute)] = AggRow(
            product_id=product_id,
            window_start=minute,
            trade_count=len(ordered),
            volume=volume,
            notional=notional,
            open_price=ordered[0].price,
            high_price=max(t.price for t in ordered),
            low_price=min(t.price for t in ordered),
            close_price=ordered[-1].price,
            first_trade_id=ordered[0].trade_id,
            last_trade_id=ordered[-1].trade_id,
        )
    return rows


def fetch_serve_rows(
    products: list[str],
    start: datetime,
    end: datetime,
) -> dict[tuple[str, datetime], AggRow]:
    pg_env = load_pg_env()
    dsn = pg_env.get("PG_DSN") or f"postgresql://streamagg@localhost:{pg_env.get('PG_PORT', '5432')}/streamagg"
    password = pg_env.get("PGPASSWORD")

    query = """
        select product_id,
               window_start,
               trade_count,
               volume,
               notional,
               open_price,
               high_price,
               low_price,
               close_price,
               first_trade_id,
               last_trade_id
        from serve.agg_1m
        where product_id = any(%s)
          and window_start >= %s
          and window_start < %s
        order by product_id, window_start
    """
    rows: dict[tuple[str, datetime], AggRow] = {}
    kwargs = {"password": password} if password else {}
    with psycopg.connect(dsn, **kwargs) as conn, conn.cursor() as cur:
        cur.execute(query, (products, start, end))
        for rec in cur.fetchall():
            ws = rec[1].astimezone(UTC)
            row = AggRow(
                product_id=rec[0],
                window_start=ws,
                trade_count=int(rec[2]),
                volume=rec[3],
                notional=rec[4],
                open_price=rec[5],
                high_price=rec[6],
                low_price=rec[7],
                close_price=rec[8],
                first_trade_id=int(rec[9]),
                last_trade_id=int(rec[10]),
            )
            rows[(row.product_id, row.window_start)] = row
    return rows


def diff_rows(
    rest_rows: dict[tuple[str, datetime], AggRow],
    serve_rows: dict[tuple[str, datetime], AggRow],
) -> tuple[list[AggRow], list[AggRow], list[tuple[tuple[str, datetime], list[tuple[str, object, object]]]]]:
    only_rest = [rest_rows[k] for k in sorted(rest_rows.keys() - serve_rows.keys())]
    only_serve = [serve_rows[k] for k in sorted(serve_rows.keys() - rest_rows.keys())]
    value_diffs: list[tuple[tuple[str, datetime], list[tuple[str, object, object]]]] = []

    for key in sorted(rest_rows.keys() & serve_rows.keys()):
        r_row = rest_rows[key]
        s_row = serve_rows[key]
        mismatches: list[tuple[str, object, object]] = []
        for field in COMPARE_FIELDS:
            r_val = getattr(r_row, field)
            s_val = getattr(s_row, field)
            if r_val != s_val:
                mismatches.append((field, r_val, s_val))
        if mismatches:
            value_diffs.append((key, mismatches))

    return only_rest, only_serve, value_diffs


def fmt_val(val: object) -> str:
    return format(val, "f") if isinstance(val, Decimal) else str(val)


def format_row(row: AggRow) -> str:
    return (
        f"{row.product_id} {iso_z(row.window_start)} "
        f"count={row.trade_count} vol={fmt_val(row.volume)} notional={fmt_val(row.notional)} "
        f"ohlc=({fmt_val(row.open_price)}, {fmt_val(row.high_price)}, "
        f"{fmt_val(row.low_price)}, {fmt_val(row.close_price)}) "
        f"ids=[{row.first_trade_id}..{row.last_trade_id}]"
    )


def format_report(
    start: datetime,
    end: datetime,
    products: list[str],
    stats: dict[str, tuple[int, int, str, int, int, int]],
    gaps: list[str],
    only_rest: list[AggRow],
    only_serve: list[AggRow],
    value_diffs: list[tuple[tuple[str, datetime], list[tuple[str, object, object]]]],
) -> str:
    lines: list[str] = [
        f"REST ORACLE REPORT: [{iso_z(start)}, {iso_z(end)})",
        f"Products: {', '.join(products)}",
        "",
        "Per-product summary:",
        f"{'product_id':<10} {'pages':>5} {'trades':>7} {'trade_ids':<25} {'gaps':>4} {'rest_rows':>9} {'serve_rows':>10}",
    ]
    total_rest = 0
    total_serve = 0
    for pid in products:
        pages, trades, id_span, gap_cnt, r_cnt, s_cnt = stats[pid]
        total_rest += r_cnt
        total_serve += s_cnt
        lines.append(
            f"{pid:<10} {pages:>5} {trades:>7} {id_span:<25} {gap_cnt:>4} {r_cnt:>9} {s_cnt:>10}"
        )

    lines.extend(["", f"Trade ID contiguity gaps ({len(gaps)}):"])
    if gaps:
        lines.extend(f"  - {g}" for g in gaps)
    else:
        lines.append("  none")

    lines.extend(["", f"Rows only in REST ({len(only_rest)}):"])
    if only_rest:
        lines.extend(f"  - {format_row(r)}" for r in only_rest)
    else:
        lines.append("  none")

    lines.extend(["", f"Rows only in serve ({len(only_serve)}):"])
    if only_serve:
        lines.extend(f"  - {format_row(r)}" for r in only_serve)
    else:
        lines.append("  none")

    lines.extend(["", f"Rows with differing columns ({len(value_diffs)}):"])
    if value_diffs:
        for (pid, ws), mismatches in value_diffs:
            lines.append(f"  - {pid} {iso_z(ws)}:")
            for field, r_val, s_val in mismatches:
                lines.append(f"      {field}: rest={fmt_val(r_val)} serve={fmt_val(s_val)}")
    else:
        lines.append("  none")

    lines.extend(
        [
            "",
            (
                f"SUMMARY: rest_rows={total_rest} serve_rows={total_serve} "
                f"only_in_rest={len(only_rest)} only_in_serve={len(only_serve)} "
                f"differing_rows={len(value_diffs)} gaps={len(gaps)}"
            ),
        ]
    )
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Independent Coinbase REST oracle comparing against serve.agg_1m."
    )
    parser.add_argument("--start", required=True, help="Start UTC ISO timestamp (inclusive)")
    parser.add_argument("--end", required=True, help="End UTC ISO timestamp (exclusive)")
    parser.add_argument(
        "--products",
        default=",".join(DEFAULT_PRODUCTS),
        help="Comma-separated product IDs (default: all 6 products)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Optional path to write the full diff report",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    start = parse_utc(args.start)
    end = parse_utc(args.end)
    if start >= end:
        print(f"error: --start ({args.start}) must be before --end ({args.end})", file=sys.stderr)
        return 2
    if start.second != 0 or start.microsecond != 0 or end.second != 0 or end.microsecond != 0:
        print("error: --start and --end must be whole UTC minutes", file=sys.stderr)
        return 2

    products = [p.strip() for p in args.products.split(",") if p.strip()]
    base_url = os.environ.get("COINBASE_REST_URL", DEFAULT_REST_URL)

    rest_rows: dict[tuple[str, datetime], AggRow] = {}
    all_gaps: list[str] = []
    product_meta: dict[str, tuple[int, int, str, int, int]] = {}
    next_allowed = [0.0]

    with httpx.Client(headers={"User-Agent": USER_AGENT}, timeout=20.0) as client:
        for pid in products:
            trades, gaps, pages = fetch_product_trades(
                client, base_url, pid, start, end, next_allowed
            )
            agg = aggregate_trades(pid, trades)
            rest_rows.update(agg)
            all_gaps.extend(gaps)
            id_span = f"{trades[0].trade_id}..{trades[-1].trade_id}" if trades else "-"
            product_meta[pid] = (pages, len(trades), id_span, len(gaps), len(agg))

    serve_rows = fetch_serve_rows(products, start, end)
    stats: dict[str, tuple[int, int, str, int, int, int]] = {}
    for pid in products:
        pages, n_trades, id_span, n_gaps, r_cnt = product_meta[pid]
        s_cnt = sum(1 for (p, _) in serve_rows if p == pid)
        stats[pid] = (pages, n_trades, id_span, n_gaps, r_cnt, s_cnt)

    only_rest, only_serve, value_diffs = diff_rows(rest_rows, serve_rows)
    report = format_report(
        start, end, products, stats, all_gaps, only_rest, only_serve, value_diffs
    )
    sys.stdout.write(report)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(report, encoding="utf-8")

    return 0 if not (only_rest or only_serve or value_diffs or all_gaps) else 1


if __name__ == "__main__":
    raise SystemExit(main())
