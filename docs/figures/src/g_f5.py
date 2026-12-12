from lib import *

f = Fig(
    "fig-5-late-correction",
    "Late path and Spark correction",
    "A late trade lands in trades_late and makes its day dirty; for a given --day, Spark gates, recomputes from trades, diffs by kind, and with --apply writes the correction kinds in one transaction keyed by run_id; bug kinds are recorded and paged, not applied.",
    1456,
    960,
)
f.heading("Late path and Spark correction", "(a late trade makes day D dirty; --day D recomputes it)")
# top row
f.core(40, 120, 250, 116, "Kafka", "kafka", ["trades_late"])
f.tabs(40, 236, 250, ["Flink side output"])
f.core(390, 120, 260, 116, "Kafka", "kafka", ["trades"])
f.tabs(390, 236, 260, ["every trade"])
f.arrow([(165, 272), (165, 336)], dash="8,6")
f.lab(179, 312, "operator picks day D", "start")
# container
f.box(20, 336, 1416, 300, MINT, 3)
f.text(40, 372, "spark_oracle.py --day D", 20, 700, "#000", "start", True)
f.arrow([(520, 272), (520, 396)])
f.lab(534, 312, "batch read", "start")
X = [(40, 280), (370, 280), (700, 280), (1030, 380)]
Y = 396
stages = [
    ("1  Gate", ["watermark past cutoff", "serve caught up", "retention intact"]),
    ("2  Recompute", ["trades to end offsets", "read_committed", "count, volume, OHLC"]),
    ("3  Diff", ["full join, serve.agg_1m", "windows of day D", "one kind per window"]),
    ("4  Apply", [None, None, None, None, "one txn, keyed by run_id"]),
]
for i in range(3):
    f.arrow([(X[i][0] + X[i][1], Y + 105), (X[i + 1][0], Y + 105)])
for (t, ls), (x, w) in zip(stages, X):
    f.box(x, Y, w, 220, "#fff", 3)
    f.text(x + 20, Y + 40, t, 28, 700, "#000", "start")
    for j, s in enumerate(ls):
        if s:
            f.text(x + 20, Y + 78 + j * 28, s, 20, 400, "#222", "start")
f.text(1050, Y + 78, "only with", 20, 700, "#000", "start")
f.text(1146, Y + 78, "--apply", 18, 700, "#000", "start", True)
f.text(1050, Y + 106, "upserts", 20, 400, "#222", "start")
f.text(1050, Y + 132, "missing_in_stream", 18, 700, "#222", "start", True)
f.text(1050, Y + 158, "stream_behind", 18, 700, "#222", "start", True)
f.chip(54, Y + 166, "Refused: exit 2, 3", 240, 36, "red")
f.chip(384, Y + 166, "Refused: exit 4", 240, 36, "red")
# bugs under Diff
f.arrow([(840, Y + 220), (840, 690)])
f.text(840, 722, "bugs: with --apply, paged", 20, 700, RED)
f.text(840, 748, "never applied", 20, 700, RED)
f.chip(750, 768, "stream_ahead", 180, 36, "red")
f.chip(750, 812, "value_mismatch", 180, 36, "red")
f.chip(750, 856, "extra_in_stream", 180, 36, "red")
# apply -> postgres
f.arrow([(1220, Y + 220), (1220, 690)])
f.lab(1234, 662, "one txn", "start")
f.core(1030, 690, 380, 80, "PostgreSQL", "postgres", [], size=26)
f.tabs(1030, 770, 380, ["serve.agg_1m", "ops.recon_run"])
f.tabs(1030, 810, 380, ["ops.recon_diff", "ops.alert"])
f.chip(1030, 856, "rerun, same rows: no-op", 380, 44, "purple", 22)
f.caption("(sources: CAPTIONS.md)", 940)
f.save()
