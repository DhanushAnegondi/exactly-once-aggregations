from collections import Counter

from confluent_kafka import Consumer, TopicPartition

from streamagg.trade import parse_agg

c = Consumer({"bootstrap.servers": "127.0.0.1:9092", "group.id": "agg-fires", "isolation.level": "read_committed", "enable.auto.commit": False})
tp = TopicPartition("agg_1m", 0, 0)
_, end = c.get_watermark_offsets(tp, timeout=10)
c.assign([tp])
fires, windows, last = Counter(), {}, -1
drops, top = Counter(), {}
while last < end - 1:
    msgs = c.consume(5000, 10)
    if not msgs:
        break
    for m in msgs:
        if m.error():
            raise SystemExit(f"kafka error {m.error()}")
        a = parse_agg(m.value())
        last = m.offset()
        fires[a.product_id] += 1
        windows.setdefault(a.product_id, set()).add(a.window_start)
        key = (a.product_id, a.window_start)
        drops[a.product_id] += a.trade_count <= top.get(key, 0)
        top[key] = max(a.trade_count, top.get(key, 0))
c.close()
for product in sorted(fires):
    print(f"{product} fires={fires[product]} windows={len(windows[product])} refires={fires[product] - len(windows[product])} count_drops={drops[product]}")
