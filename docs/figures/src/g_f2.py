from lib import *

f = Fig(
    "fig-2-checkpoint-2pc",
    "Checkpoint barrier and two-phase commit",
    "The sink transaction is open since checkpoint N-1; the barrier flushes and pre-commits it; records become visible to read_committed only after checkpoint complete.",
    1456,
    1280,
)
f.heading("Checkpoint barrier and two-phase commit", "(one checkpoint = one commit unit, every 30 s)")
X = [120, 358, 596, 834, 1072, 1310]
names = [
    ("JobManager", CREAM, "flink"),
    ("KafkaSource", LAV, None),
    ("window operator", LAV, None),
    ("KafkaSink", LAV, None),
    ("agg_1m", LAV, "kafka"),
    ("serve", "#fff", "python"),
]
for x in X:
    f.line([(x, 210), (x, 1200)], 2, "6,8")


def msg(a, b, y, s):
    d = 8 if X[b] > X[a] else -8
    f.arrow([(X[a] + d, y), (X[b] - d, y)])
    f.lab((X[a] + X[b]) / 2, y - 14, s, halo=True)


def note(i, y, s):
    f.lab(X[i] + 14, y, s, "start")


msg(3, 4, 270, "txn open since N-1")
f.chip(X[4] + 14, 292, "invisible to read_committed", 330)
msg(0, 1, 380, "trigger checkpoint N")
note(1, 430, "snapshot offsets")
msg(1, 2, 500, "barrier N")
note(2, 550, "snapshot state")
msg(2, 3, 620, "barrier N")
msg(3, 4, 710, "flush, pre-commit")
msg(3, 0, 800, "ack checkpoint N")
msg(0, 3, 890, "checkpoint N complete")
msg(3, 4, 980, "commit txn")
f.chip(X[4] - 110, 1010, "records visible", 220, 40, "purple", 22)
msg(5, 4, 1120, "poll (read_committed)")
for i, (n, c, lg) in enumerate(names):
    x = X[i] - 100
    f.box(x, 130, 200, 80, c, 5 if c == LAV else 2 if c == CREAM else 3)
    if lg:
        f.logo(lg, x + 12, 142, 30)
        f.text(x + 50, 178, n, 22, 700, PERI if c == LAV else "#000", "start")
    else:
        f.text(X[i], 178, n, 22, 700, PERI if c == LAV else "#000")
f.caption("(sources: CAPTIONS.md)", 1250)
f.save()
