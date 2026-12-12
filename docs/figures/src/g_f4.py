from lib import *

f = Fig(
    "fig-4-serve-txn",
    "The serve transaction",
    "serve takes an advisory lock once at start, consumes a batch outside the transaction, then collapses, upserts and advances the offset in one Postgres transaction.",
    1456,
    1020,
)
f.heading("The serve transaction", "(one Postgres transaction per poll batch)")
# 0 lock, once, outside everything
f.box(410, 130, 620, 100, "#fff", 3)
f.text(436, 168, "0  advisory lock", 26, 700, "#000", "start")
f.text(436, 206, "pg_try_advisory_lock", 18, 700, "#222", "start", True)
f.text(660, 206, "once, at start", 20, 400, "#222", "start")
f.arrow([(1030, 180), (1090, 180)])
f.chip(1090, 162, "second serve: skipped", 300, 36, "red")
f.arrow([(720, 230), (720, 290)])
# 1 consume, outside the transaction
f.core(40, 280, 250, 120, "Kafka", "kafka", ["agg_1m"])
f.tabs(40, 400, 250, ["read_committed"])
f.arrow([(290, 340), (410, 340)])
f.lab(350, 322, "<= 500")
f.box(410, 290, 620, 100, "#fff", 3)
f.text(436, 328, "1  consume", 26, 700, "#000", "start")
f.text(436, 366, "consume(500, 1.0 s)", 18, 700, "#222", "start", True)
f.arrow([(720, 390), (720, 440)])
# the transaction
f.box(380, 440, 680, 500, MINT, 3)
f.text(404, 476, "conn.transaction()", 20, 700, "#000", "start", True)
steps = [
    ("2  collapse the batch", "highest trade_count wins"),
    ("3  guarded upsert", "excluded.trade_count > stored"),
    ("4  offset compare-and-set", "where next_offset = expected"),
]
ys = [500, 650, 800]
for i in range(2):
    f.arrow([(720, ys[i] + 100), (720, ys[i + 1])])
for i, ((t, c), y) in enumerate(zip(steps, ys)):
    f.box(410, y, 620, 100, "#fff", 3)
    f.text(436, y + 40, t, 26, 700, "#000", "start")
    if i == 0:
        f.text(436, y + 76, c, 22, 400, "#222", "start")
    else:
        f.text(436, y + 76, c, 18, 700, "#222", "start", True)
f.arrow([(410, 850), (340, 850)])
f.chip(40, 832, "Fenced: rollback, exit 75", 300, 36, "red")
f.arrow([(1060, 700), (1160, 700)])
f.lab(1110, 682, "commit")
f.core(1160, 660, 256, 80, "PostgreSQL", "postgres", [], size=26)
f.tabs(1160, 740, 256, ["serve.agg_1m"])
f.tabs(1160, 776, 256, ["ops.consumer_offset"])
f.caption("(sources: CAPTIONS.md)", 1000)
f.save()
