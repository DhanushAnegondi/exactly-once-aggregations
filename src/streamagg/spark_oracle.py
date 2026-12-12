import argparse
import hashlib
import json
import os
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SETTLE = timedelta(minutes=10)
VALUES = (
    "trade_count",
    "volume",
    "notional",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "first_trade_id",
    "last_trade_id",
)
FIELDS = ("product_id", "window_start") + VALUES
CORRECTED = ("missing_in_stream", "stream_behind")
GATE, RETENTION, REJECTED = 2, 3, 4

Row = dict[str, Any]
Key = tuple[str, datetime]


class Refused(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Diff:
    kind: str
    product_id: str
    window_start: datetime
    stream_row: Row | None
    batch_row: Row | None


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")
    return value


def instant(text: str) -> datetime:
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError(f"expected an offset or Z: {text!r}")
    return value.astimezone(UTC)


def row_json(row: Row | None) -> dict[str, Any] | None:
    return None if row is None else {k: _json_value(row[k]) for k in FIELDS}


def run_id(day: date, rows: list[Row]) -> str:
    canonical = [
        [_json_value(v.normalize() if isinstance(v, Decimal) else v) for v in (r[k] for k in FIELDS)]
        for r in sorted(rows, key=lambda r: (r["product_id"], r["window_start"]))
    ]
    digest = hashlib.sha256(json.dumps(canonical).encode()).hexdigest()
    return f"{day.isoformat()}-{digest[:16]}"


def classify(stream: dict[Key, Row], batch: dict[Key, Row]) -> list[Diff]:
    diffs = []
    for key in sorted(stream.keys() | batch.keys()):
        s, b = stream.get(key), batch.get(key)
        if s is None:
            kind = "missing_in_stream"
        elif b is None:
            kind = "extra_in_stream"
        elif s["trade_count"] != b["trade_count"]:
            kind = "stream_behind" if s["trade_count"] < b["trade_count"] else "stream_ahead"
        elif any(s[k] != b[k] for k in VALUES):
            kind = "value_mismatch"
        else:
            continue
        diffs.append(Diff(kind, key[0], key[1], s, b))
    return diffs


def flink_watermark(base_url: str, timeout: float = 5.0) -> int | None:
    def get(path: str) -> Any:
        with urllib.request.urlopen(base_url + path, timeout=timeout) as response:
            return json.load(response)

    try:
        for job in get("/jobs/overview")["jobs"]:
            if job["state"] != "RUNNING":
                continue
            for vertex in get(f"/jobs/{job['jid']}")["vertices"]:
                if vertex["name"].startswith("TumblingEventTimeWindows"):
                    marks = get(f"/jobs/{job['jid']}/vertices/{vertex['id']}/watermarks")
                    values = [int(m["value"]) for m in marks if m["id"].endswith("currentInputWatermark")]
                    return min(values) if values else None
    except (OSError, ValueError, KeyError):
        return None
    return None


def gate_open(watermark_ms: int | None, cutoff: datetime) -> bool:
    return watermark_ms is not None and watermark_ms > int(cutoff.timestamp() * 1000)


def retention_refused(begins: dict[int, int], first_times: dict[int, datetime], day_start: datetime) -> list[int]:
    return sorted(
        p for p, begin in begins.items() if begin > 0 and (p not in first_times or first_times[p] > day_start)
    )


def apply(
    conn: psycopg.Connection,
    day: date,
    end_offsets: dict[str, Any],
    batch_rows: list[Row],
    diffs: list[Diff],
    windows_stream: int,
) -> bool:
    corrected = [d for d in diffs if d.kind in CORRECTED]
    bugs = len(diffs) - len(corrected)
    rid = run_id(day, batch_rows)
    with conn.transaction(), conn.cursor() as cur:
        inserted = cur.execute(
            "insert into ops.recon_run (run_id, day, end_offsets, windows_batch, windows_stream, corrected, bugs, finished_at)"
            " values (%s, %s, %s, %s, %s, %s, %s, now()) on conflict (run_id) do nothing returning run_id",
            (rid, day, Jsonb(end_offsets), len(batch_rows), windows_stream, len(corrected), bugs),
        ).fetchone()
        if inserted is None:
            return False
        cur.executemany(
            "insert into ops.recon_diff (run_id, product_id, window_start, kind, stream_row, batch_row)"
            " values (%s, %s, %s, %s, %s, %s)",
            [
                (rid, d.product_id, d.window_start, d.kind, Jsonb(row_json(d.stream_row)), Jsonb(row_json(d.batch_row)))
                for d in diffs
            ],
        )
        cur.executemany(
            "insert into serve.agg_1m (product_id, window_start, trade_count, volume, notional, open_price,"
            " high_price, low_price, close_price, first_trade_id, last_trade_id, source)"
            " values (%(product_id)s, %(window_start)s, %(trade_count)s, %(volume)s, %(notional)s, %(open_price)s,"
            " %(high_price)s, %(low_price)s, %(close_price)s, %(first_trade_id)s, %(last_trade_id)s, 'batch')"
            " on conflict (product_id, window_start) do update set trade_count = excluded.trade_count,"
            " volume = excluded.volume, notional = excluded.notional, open_price = excluded.open_price,"
            " high_price = excluded.high_price, low_price = excluded.low_price, close_price = excluded.close_price,"
            " first_trade_id = excluded.first_trade_id, last_trade_id = excluded.last_trade_id,"
            " source = 'batch', updated_at = now()"
            " where excluded.trade_count > serve.agg_1m.trade_count",
            [d.batch_row for d in corrected],
        )
        alerts = [("restatement", "warn", f"{len(corrected)} windows of {day} restated")] if corrected else []
        alerts += [("recon_bug", "page", f"{bugs} windows of {day} disagree beyond a restatement")] if bugs else []
        cur.executemany(
            "insert into ops.alert (raised_at, name, labels, state, severity, message)"
            " values (now(), %s, %s, 'firing', %s, %s)",
            [
                (name, Jsonb({"day": day.isoformat(), "run_id": rid}), severity, message)
                for name, severity, message in alerts
            ],
        )
    return True


def read_kafka(spark: Any, bootstrap: str, topic: str, isolation: str = "read_committed", **options: str) -> Any:
    reader = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("kafka.isolation.level", isolation)
    )
    for name, value in options.items():
        reader = reader.option(name, value)
    return reader.load()


def beginning_offsets(spark: Any, bootstrap: str, topic: str) -> dict[int, int]:
    kafka = spark._jvm.org.apache.kafka
    props = spark._jvm.java.util.Properties()
    props.put("bootstrap.servers", bootstrap)
    for name in ("key.deserializer", "value.deserializer"):
        props.put(name, "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    consumer = kafka.clients.consumer.KafkaConsumer(props)
    try:
        partitions = spark._jvm.java.util.ArrayList()
        for info in consumer.partitionsFor(topic):
            partitions.add(kafka.common.TopicPartition(topic, info.partition()))
        return {tp.partition(): offset for tp, offset in consumer.beginningOffsets(partitions).items()}
    finally:
        consumer.close()


def log_bounds(
    spark: Any,
    bootstrap: str,
    topic: str,
) -> tuple[dict[int, int], dict[int, int], dict[int, datetime]]:
    from pyspark.sql import functions as F

    ends = {
        r["partition"]: r["hi"] + 1
        for r in read_kafka(spark, bootstrap, topic).groupBy("partition").agg(F.max("offset").alias("hi")).collect()
    }
    firsts = (
        read_kafka(spark, bootstrap, topic, isolation="read_uncommitted")
        .groupBy("partition")
        .agg(F.min_by(F.expr("unix_micros(timestamp)"), "offset").alias("micros"))
        .collect()
    )
    begins = beginning_offsets(spark, bootstrap, topic)
    return ends, begins, {r["partition"]: EPOCH + timedelta(microseconds=r["micros"]) for r in firsts}


def serve_caught_up(spark: Any, bootstrap: str, positions: list[tuple[str, int, int]]) -> bool:
    return all(
        read_kafka(spark, bootstrap, topic)
        .where(f"partition = {int(partition)} and offset >= {int(next_offset)}")
        .isEmpty()
        for topic, partition, next_offset in positions
    )


def recompute(
    spark: Any,
    bootstrap: str,
    topic: str,
    ends: dict[int, int],
    scope_start: datetime,
    scope_end: datetime,
) -> tuple[list[Row], dict[str, int]]:
    from pyspark.sql import functions as F

    below_end = " or ".join(f"(partition = {int(p)} and offset < {int(o)})" for p, o in ends.items())
    raw = read_kafka(spark, bootstrap, topic).where(below_end)
    fields = F.from_json(
        F.col("value").cast("string"), "product_id string, trade_id long, price string, size string, time string"
    )
    exact = "try_cast({0} as decimal(38,18)) = try_cast(try_cast({0} as decimal(18,8)) as decimal(38,18))"
    parsed = (
        raw.select(fields.alias("j"))
        .select("j.*")
        .select(
            "product_id",
            "trade_id",
            F.expr("try_cast(price as decimal(18,8))").alias("price"),
            F.expr("try_cast(size as decimal(18,8))").alias("size"),
            F.expr("unix_micros(try_to_timestamp(time, \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'\"))").alias("micros"),
            F.expr(f"coalesce({exact.format('price')} and {exact.format('size')}, false)").alias("exact"),
        )
        .withColumn(
            "ok",
            F.expr(
                "product_id is not null and trade_id is not null and price > 0 and size > 0 and micros is not null and exact"
            ),
        )
        .withColumn("ok", F.coalesce(F.col("ok"), F.lit(False)))
    )
    read_stats = parsed.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(~F.col("ok"), 1).otherwise(0)).alias("rejected"),
        F.count_distinct(F.when(F.col("ok"), F.struct("product_id", "trade_id"))).alias("keys"),
    ).first()
    rejected = read_stats["rejected"] or 0
    stats = {
        "rows": read_stats["rows"],
        "rejected": rejected,
        "keys": read_stats["keys"],
        "duplicates": read_stats["rows"] - rejected - read_stats["keys"],
    }
    print("stats " + " ".join(f"{k}={v}" for k, v in stats.items()), flush=True)
    if rejected or stats["duplicates"]:
        raise Refused(REJECTED, f"rejected={rejected} duplicates={stats['duplicates']}: nothing written")
    start, end = int(scope_start.timestamp()), int(scope_end.timestamp())
    windows = (
        parsed.where("ok")
        .withColumn("ws", F.expr("(micros div 60000000) * 60"))
        .where((F.col("ws") >= start) & (F.col("ws") + 60 <= end))
        .groupBy("product_id", "ws")
        .agg(
            F.count("*").alias("trade_count"),
            F.sum("size").alias("volume"),
            F.sum(F.col("price") * F.col("size")).alias("notional"),
            F.min_by("price", "trade_id").alias("open_price"),
            F.max("price").alias("high_price"),
            F.min("price").alias("low_price"),
            F.max_by("price", "trade_id").alias("close_price"),
            F.min("trade_id").alias("first_trade_id"),
            F.max("trade_id").alias("last_trade_id"),
        )
        .collect()
    )
    rows = [
        {"window_start": EPOCH + timedelta(seconds=w["ws"]), **{k: w[k] for k in FIELDS if k != "window_start"}}
        for w in windows
    ]
    return sorted(rows, key=lambda r: (r["product_id"], r["window_start"])), stats


def read_serve(conn: psycopg.Connection, scope_start: datetime, scope_end: datetime) -> dict[Key, Row]:
    found = conn.execute(
        f"select {', '.join(FIELDS)} from serve.agg_1m"
        " where window_start >= %s and window_start + interval '1 minute' <= %s",
        (scope_start, scope_end),
    ).fetchall()
    return {
        (r["product_id"], r["window_start"].astimezone(UTC)): {**r, "window_start": r["window_start"].astimezone(UTC)}
        for r in found
    }


def spark_session() -> Any:
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("streamagg-oracle")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.speculation", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(
        f"spark={spark.version} tz={spark.conf.get('spark.sql.session.timeZone')} "
        f"ansi={spark.conf.get('spark.sql.ansi.enabled')}",
        flush=True,
    )
    return spark


def run(args: argparse.Namespace) -> int:
    day = date.fromisoformat(args.day)
    day_start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    cutoff = args.cutoff or day_start + timedelta(days=1) + SETTLE
    scope_end = min(cutoff - SETTLE, day_start + timedelta(days=1))
    if args.cutoff is None:
        watermark = flink_watermark(args.flink_url)
        if not gate_open(watermark, cutoff):
            raise Refused(GATE, f"flink watermark {watermark} is not past the cutoff {cutoff.isoformat()}")
    spark = spark_session()
    with psycopg.connect(os.environ["PG_DSN"], autocommit=True, row_factory=dict_row) as conn:
        positions = [
            tuple(r.values()) for r in conn.execute("select topic, partition, next_offset from ops.consumer_offset")
        ]
        if not serve_caught_up(spark, args.bootstrap, positions):
            raise Refused(GATE, "serve has not caught up with agg_1m")
        ends, begins, first_times = log_bounds(spark, args.bootstrap, args.topic)
        trimmed = retention_refused(begins, first_times, day_start)
        if trimmed:
            raise Refused(RETENTION, f"retention trimmed partitions {trimmed} past {day_start.isoformat()}")
        batch_rows, _ = recompute(spark, args.bootstrap, args.topic, ends, day_start, scope_end) if ends else ([], {})
        stream = read_serve(conn, day_start, scope_end)
        diffs = classify(stream, {(r["product_id"], r["window_start"]): r for r in batch_rows})
        print(f"day={day} windows_batch={len(batch_rows)} windows_stream={len(stream)} diffs={len(diffs)}", flush=True)
        for d in diffs:
            print(f"diff {d.kind} {d.product_id} {d.window_start.isoformat()}", flush=True)
        if args.apply:
            end_offsets = {args.topic: {str(p): o for p, o in ends.items()}}
            applied = apply(conn, day, end_offsets, batch_rows, diffs, len(stream))
            print(f"run_id={run_id(day, batch_rows)} applied={applied}", flush=True)
            return int(any(d.kind not in CORRECTED for d in diffs))
        return int(bool(diffs))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", required=True)
    parser.add_argument("--cutoff", type=instant)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--topic", default="trades")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--flink-url", default=os.environ.get("FLINK_REST_URL", "http://jobmanager:8081"))
    try:
        return run(parser.parse_args(argv))
    except Refused as refused:
        print(f"refused: {refused}", flush=True)
        return refused.code


if __name__ == "__main__":
    raise SystemExit(main())
