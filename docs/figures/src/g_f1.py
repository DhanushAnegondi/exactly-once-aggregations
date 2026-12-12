from lib import *

f = Fig(
    "fig-1-hops",
    "Exactly once, hop by hop",
    "Four hops from Coinbase to serve.agg_1m, each with one invariant and one commit unit.",
    1456,
    1180,
)
f.heading("Exactly once, hop by hop", "(each hop: one invariant, one commit unit)")
rows = [
    (
        ("actor", "Coinbase", "websocket matches", "coinbase"),
        ("core", "Kafka", "trades", "kafka"),
        "ingest",
        ["no gap, no repeat", "in each product's trade_ids"],
        "one Kafka txn per 250 ms flush",
    ),
    (
        ("core", "Kafka", "trades", "kafka"),
        ("core", "Kafka", "agg_1m, trades_late", "kafka"),
        "Flink job",
        ["records visible only after", "the checkpoint completes"],
        "one checkpoint, every 30 s",
    ),
    (
        ("core", "Kafka", "agg_1m", "kafka"),
        ("core", "PostgreSQL", "serve.agg_1m", "postgres"),
        "serve",
        ["folds agg_1m up to next_offset", "highest trade_count wins"],
        "one Postgres txn per batch",
    ),
    (
        ("core", "Kafka", "trades", "kafka"),
        ("core", "PostgreSQL", "serve.agg_1m", "postgres"),
        "Spark oracle",
        ["corrected windows equal the recompute", "bug diffs: paged, not applied"],
        "one txn per --apply run",
    ),
]
for i, (a, b, lbl, inv, unit) in enumerate(rows):
    y = 150 + i * 250
    if i:
        f.line([(40, y - 24), (1416, y - 24)], 2, "3,9")
    f.text(66, y + 84, str(i + 1), 40, 700, "#000", "middle")
    xa, xb = 110, 530
    f.arrow([(xa + 240, y + 70), (xb, y + 70)])
    f.lab((xa + 240 + xb) / 2, y + 50, lbl)
    for (kind, name, sub, lg), x in ((a, xa), (b, xb)):
        if kind == "actor":
            f.box(x, y + 10, 240, 120, CREAM, 2)
            f.logo(lg, x + 20, y + 26, 40)
            f.text(x + 72, y + 56, name, 26, 700, "#000", "start")
            f.text(x + 120, y + 104, sub, 18, 700, "#333", "middle", True)
        else:
            f.box(x, y + 10, 240, 120, LAV, 5)
            f.logo(lg, x + 16, y + 26, 38)
            f.text(x + 66, y + 54, name, 26, 700, PERI, "start")
            f.text(x + 120, y + 104, sub, 18, 700, "#000", "middle", True)
    f.text(850, y + 34, "invariant", 22, 700, GREY, "start")
    for j, s in enumerate(inv):
        f.text(850, y + 70 + j * 30, s, 22, 400, "#000", "start")
    f.text(850, y + 140, "commit and retry unit", 22, 700, GREY, "start")
    w = round(len(unit) * 12.6 + 40)
    f.box(850, y + 152, w, 48, "#fff", 3)
    f.text(850 + w / 2, y + 184, unit, 22, 700, "#000")
f.caption("(sources: CAPTIONS.md)", 1150)
f.save()
