import sys
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "scripts"))
from chaos import parse_serve_csv

from streamagg.trade import parse_agg

serve_csv, next_offset = Path(sys.argv[1]), int(sys.argv[2])
c = Consumer({"bootstrap.servers": "127.0.0.1:9092", "group.id": "agg-fold", "isolation.level": "read_committed", "enable.auto.commit": False})
tp = TopicPartition("agg_1m", 0, 0)
_, end = c.get_watermark_offsets(tp, timeout=10)
c.assign([tp])
fold, records, last_data = {}, 0, -1
while last_data < end - 1:
    msgs = c.consume(5000, 10)
    if not msgs:
        break
    for m in msgs:
        if m.error():
            raise SystemExit(f"kafka error {m.error()}")
        a = parse_agg(m.value())
        records, last_data = records + 1, m.offset()
        key = (a.product_id, a.window_start)
        if key not in fold or a.trade_count > fold[key].trade_count:
            fold[key] = a
c.close()
serve = parse_serve_csv(serve_csv.read_text())
differ = sorted(k for k in fold.keys() & serve.keys() if fold[k] != serve[k])
only_fold, only_serve = sorted(fold.keys() - serve.keys()), sorted(serve.keys() - fold.keys())
print(f"agg_1m records={records} end_offset={end} last_data_offset={last_data} fold_windows={len(fold)} serve_rows={len(serve)}")
print(f"differ={len(differ)} only_in_fold={len(only_fold)} only_in_serve={len(only_serve)} next_offset={next_offset} offset_match={next_offset == last_data + 1}")
for k in (differ + only_fold + only_serve)[:5]:
    print("  diff", k)
sys.exit(int(bool(differ or only_fold or only_serve) or next_offset != last_data + 1 or not fold))
