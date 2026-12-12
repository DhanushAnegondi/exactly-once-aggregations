import csv
import json
import statistics
import sys
from datetime import UTC, datetime
from pathlib import Path

import httpx

sys.path.insert(0, "scripts")
import chaos

from obskit.flink import checkpoint_stats, job_status

OUT = Path("docs/evidence/M3.1/latency")

with httpx.Client(base_url=chaos.FLINK_URL, timeout=10) as client:
    job = job_status(client)
    interval = client.get(f"/jobs/{job.jid}/checkpoints/config").json()["interval"]
    counts = client.get(f"/jobs/{job.jid}/checkpoints").json()["counts"]
    cp = checkpoint_stats(client, job.jid, datetime.now(UTC))
    history = client.get(f"/jobs/{job.jid}/exceptions").json().get("exceptionHistory", {}).get("entries", [])
shift = chaos.read_shift(chaos.sh)
rows = [(float(a), float(b)) for a, b in csv.reader(chaos.sh(chaos.psql_cmd(chaos.LATENCY_SQL)).splitlines())]
values = chaos.latencies(rows, shift)
with (OUT / f"raw-{interval}.csv").open("w", newline="") as f:
    csv.writer(f).writerows([("window_start_epoch", "freshness_s"), *((int(w), round(v, 3)) for (_, w), v in zip(rows, values, strict=True))])
p99 = chaos.p99(values)
line = {
    "jid": job.jid,
    "state": job.state,
    "checkpoint_interval_ms": interval,
    "windows": len(values),
    "shift_s": round(shift, 3),
    "freshness_p50_s": round(statistics.median(values), 2),
    "freshness_p99_s": round(p99, 2),
    "freshness_max_s": round(max(values), 2),
    "p99_lt_45s": p99 < 45,
    "checkpoint_p99_ms": cp.duration_p99_ms,
    "checkpoints_completed": counts["completed"],
    "checkpoints_failed": counts["failed"],
    "exceptions": len(history),
}
print(json.dumps(line))
with (OUT / "stats.jsonl").open("a") as f:
    f.write(json.dumps(line) + "\n")
