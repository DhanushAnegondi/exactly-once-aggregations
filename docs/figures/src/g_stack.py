from lib import *

H = 2160
f = Fig("stack", "As-built stack: exactly-once 1-minute trade aggregates",
        "Coinbase feed to ingest, Kafka, Flink, Kafka, serve and Postgres, with a Spark oracle, obskit and dqkit around them, and CI on GitHub Actions.", 1456, H)
f.heading("As-built stack", "(exactly-once 1-minute trade aggregates, DE-05)")
LX, LW = 40, 230          # left lane
MX, MW = 420, 340         # centre chain
RX, RW = 890, 280         # right lane
MC = MX + MW / 2
# ---- compose frame
f.box(20, 300, 1190, 1470, MINT, 3)
f.logo("docker", 40, 312, 34)
f.text(84, 338, "docker compose", 22, 700, "#000", "start")
# ---- arrows first
f.arrow([(MC, 230), (MC, 370)]); f.lab(MC + 14, 270, "ws + REST", "start")
f.arrow([(MC, 470), (MC, 550)]); f.lab(MC + 14, 516, "produce", "start")
f.arrow([(MC, 706), (MC, 790)]); f.lab(MC + 14, 754, "consume", "start")
f.arrow([(MC, 946), (MC, 1030)]); f.lab(MC + 14, 994, "2PC", "start")
f.arrow([(MC, 1186), (MC, 1270)]); f.lab(MC + 14, 1234, "consume", "start")
f.arrow([(MC, 1370), (MC, 1470)]); f.lab(MC + 14, 1426, "guarded upsert", "start")
# Spark: batch read, REST watermark, batch upsert
f.arrow([(MX, 590), (LX + LW, 590)]); f.lab(345, 572, "batch read")
f.arrow([(LX + LW, 650), (345, 650), (345, 850), (MX, 850)]); f.lab(335, 760, "REST watermark", "end")
f.arrow([(155, 706), (155, 1520), (MX, 1520)]); f.lab(345, 1502, "batch upsert")
# Flink -> flink-state
f.arrow([(MX + MW, 830), (RX, 830)]); f.lab(825, 812, "checkpoint")
# obskit reads
f.arrow([(MX + MW, 880), (825, 880), (825, 1010), (RX, 1010)]); f.lab(815, 950, "REST", "end")
f.arrow([(MX + MW, 1090), (RX, 1090)]); f.lab(825, 1072, "poll")
# obskit -> postgres, webhook
f.arrow([(RX + RW / 2, 1160), (RX + RW / 2, 1470)])
f.lab(RX + RW / 2 + 14, 1290, "polls, writes", "start"); f.text(RX + RW / 2 + 14, 1322, "ops.metric,", 18, 700, "#333", "start", True); f.text(RX + RW / 2 + 14, 1348, "ops.alert", 18, 700, "#333", "start", True)
f.arrow([(RX + RW, 1070), (1290, 1070)]); f.lab(1250, 1052, "POST")
# dqkit -> postgres
f.arrow([(LX + LW, 1640), (MX, 1640)]); f.text(345, 1622, "ops.metric", 18, 700, GREY, "middle", True)
# ---- Coinbase
f.actor(MX, 130, MW, 100, "Coinbase", [], logo=None) if False else None
f.box(MX, 130, MW, 100, CREAM, 2); f.logo("coinbase", MX + 20, 150, 40)
f.text(MX + 76, 176, "Coinbase", 26, 700, "#000", "start"); f.lab(MX + 76, 208, "Exchange feed", "start")
# ---- centre chain
f.box(MX, 370, MW, 100, "#fff", 3); f.logo("python", MX + 14, 384, 34)
f.text(MX + 60, 412, "ingest", 28, 700, "#000", "start"); f.text(MX + 60, 450, "1 txn / 250 ms", 18, 700, "#333", "start", True)
f.core(MX, 550, MW, 120, "Kafka", "kafka", ["trades"]); f.tabs(MX, 670, MW, ["6 partitions"])
f.core(MX, 790, MW, 120, "Flink job", "flink", ["PyFlink 2.3.1"]); f.tabs(MX, 910, MW, ["RocksDB", "30 s checkpoint"])
f.core(MX, 1030, MW, 120, "Kafka", "kafka", ["agg_1m, trades_late"]); f.tabs(MX, 1150, MW, ["1 partition each"])
f.box(MX, 1270, MW, 100, "#fff", 3); f.logo("python", MX + 14, 1284, 34)
f.text(MX + 60, 1312, "serve", 28, 700, "#000", "start"); f.text(MX + 60, 1350, "read_committed", 18, 700, "#333", "start", True)
# ---- left lane
f.core(LX, 550, LW, 120, "Spark", "spark", ["batch oracle"]); f.tabs(LX, 670, LW, ["read_committed"])
f.box(LX, 1580, LW, 130, "#fff", 3); f.logo("python", LX + 14, 1594, 34)
f.text(LX + 60, 1622, "dqkit run", 26, 700, "#000", "start"); f.text(LX + 16, 1670, "dq/checks/*.sql", 18, 700, "#333", "start", True)
# ---- right lane
f.card(RX, 770, RW, 130, "flink-state", ["/flink/checkpoints", "/flink/savepoints"])
f.box(RX, 980, RW, 180, "#fff", 3); f.logo("python", RX + 14, 994, 34)
f.text(RX + 60, 1022, "obskit watch", 26, 700, "#000", "start"); f.lab(RX + 16, 1080, "polls every 10 s", "start", fill="#333")
f.lab(RX + 16, 1112, "alerts to webhook", "start", fill="#333")
# ---- webhook (outside the frame)
f.box(1290, 1010, 146, 120, CREAM, 2)
f.text(1363, 1056, "webhook", 24, 700); f.lab(1363, 1086, "one try", size=20, fill="#333"); f.lab(1363, 1110, "no retry", size=20, fill="#333")
# ---- postgres
f.box(MX, 1470, 750, 270, LAV, 5)
f.logo("postgres", MX + 20, 1486, 44); f.text(MX + 76, 1518, "PostgreSQL", 30, 700, PERI, "start"); f.text(MX + 76, 1548, "postgres:17.12", 18, 700, "#000", "start", True)
f.card(MX + 24, 1570, 240, 150, "serve", ["agg_1m", "agg_1h (view)", "agg_1d (view)"])
f.card(MX + 290, 1570, 436, 150, "ops", [])
for i, s in enumerate(["consumer_offset", "recon_run", "recon_diff"]):
    f.text(MX + 310, 1636 + i * 26, s, 18, 700, "#000", "start", True)
for i, s in enumerate(["metric", "alert"]):
    f.text(MX + 540, 1636 + i * 26, s, 18, 700, "#000", "start", True)
# ---- CI
f.line([(40, 1810), (1416, 1810)], 2, "3,9")
f.actor(20, 1860, 250, 130, "GitHub Actions", [".github/workflows/ci.yml"], logo="gha") if False else None
f.box(20, 1860, 250, 150, CREAM, 2); f.logo("gha", 145 - 20, 1872, 40)
f.text(145, 1946, "GitHub Actions", 24, 700); f.text(145, 1976, "ci.yml", 18, 700, "#333", "middle", True)
f.arrow([(270, 1935), (330, 1935)])
f.box(330, 1850, 1106, 230, MINT, 3)
f.text(350, 1886, "job test, ubuntu-latest", 20, 700, "#000", "start")
x = 350
steps = [("uv sync --locked", 210), ("ruff check", 150), ("pytest unit", 160), ("pytest integration", 230)]
for i, (s, w) in enumerate(steps):
    f.box(x, 1906, w, 56, "#fff", 2)
    f.text(x + w / 2, 1941, s, 18, 700, "#000", "middle", True)
    if i < len(steps) - 1:
        f.arrow([(x + w, 1934), (x + w + 36, 1934)], 2)
    x += w + 36
f.lab(350, 2000, "services", "start")
f.core(350, 2014, 340, 56, "", "postgres", []); f.text(430, 2050, "postgres:17.12", 18, 700, "#000", "start", True)
f.core(720, 2014, 380, 56, "", "kafka", []); f.text(800, 2050, "apache/kafka:4.4.0", 18, 700, "#000", "start", True)
f.caption("(sources: CAPTIONS.md)", 2136)
f.save()
