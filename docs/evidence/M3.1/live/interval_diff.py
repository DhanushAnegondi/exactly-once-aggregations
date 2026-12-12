import csv
import sys
from collections import defaultdict
from decimal import Decimal


def per_hour(path: str) -> dict[tuple[str, str], list]:
    out: dict[tuple[str, str], list] = defaultdict(lambda: [0, 0, Decimal(0)])
    with open(path) as f:
        for r in csv.DictReader(f):
            if r["window_start"] >= sys.argv[3]:
                continue
            acc = out[(r["window_start"][:13], r["product_id"])]
            acc[0] += 1
            acc[1] += int(r["trade_count"])
            acc[2] += Decimal(r["notional"])
    return out


before, after = per_hour(sys.argv[1]), per_hour(sys.argv[2])
print("hour product rows_before rows_after trades_before trades_after trades_delta notional_delta")
for key in sorted(before.keys() | after.keys()):
    b, a = before.get(key, [0, 0, Decimal(0)]), after.get(key, [0, 0, Decimal(0)])
    if b != a:
        print(*key, b[0], a[0], b[1], a[1], a[1] - b[1], a[2] - b[2])
