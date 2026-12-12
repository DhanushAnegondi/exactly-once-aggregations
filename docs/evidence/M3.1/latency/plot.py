import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = Path("docs/evidence/M3.1/latency")
SLO_S = 45

stats = sorted((json.loads(line) for line in (HERE / "stats.jsonl").read_text().splitlines()), key=lambda s: s["checkpoint_interval_ms"])
x = [s["checkpoint_interval_ms"] / 1000 for s in stats]
p50 = [s["freshness_p50_s"] for s in stats]
p99 = [s["freshness_p99_s"] for s in stats]

fig, ax = plt.subplots(figsize=(6.4, 4), dpi=150)
ax.plot(x, p99, "o-", color="#f47230", lw=2, ms=6, label="p99 measured")
ax.plot(x, p50, "o-", color="#257de0", lw=2, ms=6, label="p50 measured")
ax.plot(x, [14 + 0.99 * v for v in x], "--", color="#666666", lw=1.5, label="p99 predicted, 14 + 0.99 x interval")
ax.axhline(SLO_S, color="#191919", lw=1, ls=":")
ax.text(x[0], SLO_S + 1, "SLO p99 < 45 s", color="#191919", fontsize=8, va="bottom")
for xi, yi in zip(x, p99, strict=True):
    ax.annotate(f"{yi:.1f}", (xi, yi), textcoords="offset points", xytext=(0, 7), ha="center", fontsize=8, color="#191919")
ax.set_xticks(x)
ax.set_xlabel("checkpoint interval (s)")
ax.set_ylabel("freshness, window end to row in serve.agg_1m (s)")
ax.set_title("Freshness by checkpoint interval, 15 min ws replay", fontsize=10)
ax.set_ylim(0, max([*p99, 14 + 0.99 * x[-1], SLO_S]) * 1.12)
ax.grid(axis="y", color="#e5e5e5", lw=0.8)
ax.spines[["top", "right"]].set_visible(False)
ax.legend(frameon=False, fontsize=8, loc="upper left")
fig.tight_layout()
fig.savefig(HERE / "latency.png")
