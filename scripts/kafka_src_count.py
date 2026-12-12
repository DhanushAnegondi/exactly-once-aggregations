import collections
import json
import sys

from confluent_kafka import Consumer, TopicPartition

lo, hi = sys.argv[1], sys.argv[2]
c = Consumer(
    {
        "bootstrap.servers": "127.0.0.1:9092",
        "group.id": "kafka-src-count",
        "isolation.level": "read_committed",
        "enable.auto.commit": False,
    }
)
counts, ids = collections.Counter(), collections.defaultdict(list)
for p in range(6):
    _, end = c.get_watermark_offsets(TopicPartition("trades", p))
    c.assign([TopicPartition("trades", p, 0)])
    pos = 0
    while pos < end - 1:
        msgs = c.consume(5000, 10)
        if not msgs:
            break
        for m in msgs:
            pos = m.offset()
            if m.error():
                continue
            t = json.loads(m.value())
            if lo <= t["time"][:19] < hi:
                counts[(t["product_id"], t["src"])] += 1
                ids[t["product_id"]].append(t["trade_id"])
    print(f"partition {p}: read to offset {pos} of end {end}", file=sys.stderr)
print(sorted(counts.items()))
for k, v in sorted(ids.items()):
    print(k, "n", len(v), "distinct", len(set(v)), "min", min(v), "max", max(v))
