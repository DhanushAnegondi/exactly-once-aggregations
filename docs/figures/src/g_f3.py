from lib import *

f = Fig(
    "fig-3-event-time",
    "Event time, watermark and allowed lateness",
    "Where the watermark stands when a trade arrives decides whether it joins the window, re-fires it, or goes to trades_late.",
    1456,
    920,
)
f.heading("Event time, watermark, allowed lateness", "(one 1-minute window ending at W, by trade time)")
segs = [
    (60, 430, MINT, "window open", "watermark < W", "joins the window"),
    (490, 520, LAV, "allowed lateness, 10 min", "W <= watermark < W + 10 min", "re-fires the window"),
    (1010, 386, "#fff", "window state dropped", "watermark >= W + 10 min", "goes to side output"),
]
for x, w, c, t, cond, out in segs:
    cx = x + w / 2
    f.arrow([(cx, 244), (cx, 330)])
    f.card(cx - 150, 150, 300, 94, "trade arrives", [out], mono=False)
f.box(60, 330, 430, 150, MINT, 3)
f.box(490, 330, 520, 150, LAV, 5)
f.box(1010, 330, 386, 150, "#fff", 3)
for x, w, c, t, cond, out in segs:
    f.text(x + w / 2, 376, t, 26, 700, PERI if c == LAV else "#000")
    f.text(x + w / 2, 418, cond, 18, 700, "#000", "middle", True)
f.chip(1010 + 386 / 2 - 80, 436, "trades_late", 160, 36, "red")
f.arrow([(60, 520), (1410, 520)])
for x, a, b in ((490, "W", "window end"), (1010, "W + 10 min", "allowed_lateness(600000 ms)")):
    f.line([(x, 480), (x, 535)], 3)
    f.text(x, 572, a, 24, 700)
    if x == 490:
        f.lab(x, 602, b)
    else:
        f.text(x, 602, b, 18, 400, GREY, "middle", True)
f.lab(1396, 572, "watermark", "end")
f.box(60, 670, 640, 150, "#fff", 3)
f.text(90, 714, "watermark", 28, 700, "#000", "start")
f.text(90, 752, "per partition: max event time - 2 s; min of active", 22, 400, "#000", "start")
f.text(90, 790, "for_bounded_out_of_orderness(2 s)", 18, 700, "#000", "start", True)
f.box(756, 670, 640, 150, "#fff", 3)
f.text(786, 714, "idleness", 28, 700, "#000", "start")
f.text(786, 752, "idle 10 s: not waited for", 22, 400, "#000", "start")
f.text(786, 790, "with_idleness(10 s)", 18, 700, "#000", "start", True)
f.caption("(sources: CAPTIONS.md)", 880)
f.save()
