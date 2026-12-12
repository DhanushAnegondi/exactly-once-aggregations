import logging
import os
import sys
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime
from typing import Literal

import psycopg
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)

from streamagg.trade import Agg, TradeError, parse_agg

PARTITION = 0
log = logging.getLogger("streamagg.serve")

STORED = (
    "select product_id, window_start, trade_count, volume, notional, open_price, high_price,"
    " low_price, close_price, first_trade_id, last_trade_id"
    " from serve.agg_1m"
    " where (product_id, window_start) in (select * from unnest(%s::text[], %s::timestamptz[]))"
)
UPSERT = (
    "insert into serve.agg_1m (product_id, window_start, trade_count, volume, notional, open_price,"
    " high_price, low_price, close_price, first_trade_id, last_trade_id, source)"
    " values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'stream')"
    " on conflict (product_id, window_start) do update set"
    " trade_count = excluded.trade_count, volume = excluded.volume, notional = excluded.notional,"
    " open_price = excluded.open_price, high_price = excluded.high_price,"
    " low_price = excluded.low_price, close_price = excluded.close_price,"
    " first_trade_id = excluded.first_trade_id, last_trade_id = excluded.last_trade_id,"
    " source = excluded.source, updated_at = now()"
    " where excluded.trade_count > serve.agg_1m.trade_count"
)
CONFLICT_METRIC = "insert into ops.metric (name, observed_at, value) values ('serve_version_conflict', now(), %s)"
ADVANCE = "update ops.consumer_offset set next_offset = %s where topic = %s and partition = %s and next_offset = %s"


class Fenced(RuntimeError):
    pass


def collapse(aggs: Iterable[Agg]) -> tuple[list[Agg], int]:
    best: dict[tuple[str, datetime], Agg] = {}
    payloads: dict[tuple[str, datetime, int], set[Agg]] = defaultdict(set)
    for a in aggs:
        key = (a.product_id, a.window_start)
        payloads[(*key, a.trade_count)].add(a)
        if key not in best or a.trade_count > best[key].trade_count:
            best[key] = a
    conflicts = sum(len(p) - 1 for p in payloads.values())
    return [best[k] for k in sorted(best)], conflicts


def write_aggs(conn: psycopg.Connection, aggs: list[Agg]) -> None:
    rows, conflicts = collapse(aggs)
    found = conn.execute(STORED, ([r.product_id for r in rows], [r.window_start for r in rows]))
    stored = {(r[0], r[1]): Agg(*r) for r in found}
    conflicts += sum(
        1
        for r in rows
        if (s := stored.get((r.product_id, r.window_start))) is not None and s.trade_count == r.trade_count and s != r
    )
    conn.cursor().executemany(
        UPSERT,
        [
            (
                r.product_id,
                r.window_start,
                r.trade_count,
                r.volume,
                r.notional,
                r.open_price,
                r.high_price,
                r.low_price,
                r.close_price,
                r.first_trade_id,
                r.last_trade_id,
            )
            for r in rows
        ],
    )
    if conflicts:
        conn.execute(CONFLICT_METRIC, (float(conflicts),))


def advance_offset(conn: psycopg.Connection, topic: str, expected: int, next_offset: int) -> None:
    moved = conn.execute(ADVANCE, (next_offset, topic, PARTITION, expected)).rowcount
    if moved == 0:
        raise Fenced(f"{topic}[{PARTITION}] offset is no longer {expected}")


def decode(messages: list[Message]) -> list[Agg]:
    aggs = []
    for m in messages:
        if m.error():
            raise KafkaException(m.error())
        try:
            aggs.append(parse_agg(m.value() or b""))
        except TradeError as e:
            raise TradeError(f"offset {m.offset()}: {e}") from e
    return aggs


def at_log_end(consumer: Consumer, tp: TopicPartition) -> bool:
    try:
        _, high = consumer.get_watermark_offsets(tp, timeout=10.0, cached=False)
    except KafkaException as e:
        if e.args[0].code() != KafkaError._DESTROY_BROKER:
            raise
        return False
    return consumer.position([tp])[0].offset >= high


def run(
    dsn: str,
    bootstrap: str,
    topic: str,
    *,
    batch_size: int = 500,
    poll_timeout_s: float = 1.0,
    stop_at_end: bool = False,
) -> Literal["skipped", "drained"]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        locked = conn.execute("select pg_try_advisory_lock(hashtext('streamagg-serve'))").fetchone()
        if not locked or not locked[0]:
            log.warning("another serve holds the lock; exiting")
            return "skipped"
        stored = conn.execute(
            "select next_offset from ops.consumer_offset where topic = %s and partition = %s",
            (topic, PARTITION),
        ).fetchone()
        if stored is None:
            raise LookupError(f"ops.consumer_offset has no row for {topic}[{PARTITION}]")
        position = stored[0]
        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": "streamagg-serve",
                "isolation.level": "read_committed",
                "enable.auto.commit": False,
                "auto.offset.reset": "error",
            }
        )
        try:
            tp = TopicPartition(topic, PARTITION, position)
            consumer.assign([tp])
            while True:
                messages = consumer.consume(batch_size, poll_timeout_s)
                if not messages:
                    if stop_at_end and at_log_end(consumer, tp):
                        return "drained"
                    continue
                aggs = decode(messages)
                following = messages[-1].offset() + 1
                with conn.transaction():
                    write_aggs(conn, aggs)
                    advance_offset(conn, topic, position, following)
                position = following
        finally:
            consumer.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    try:
        outcome = run(
            os.environ.get("PG_DSN", "postgresql://streamagg@localhost:5432/streamagg"),
            os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
            os.environ.get("AGG_TOPIC", "agg_1m"),
        )
    except Fenced:
        log.exception("offset moved under this serve")
        sys.exit(75)
    except TradeError:
        log.exception("undecodable record; partition stopped")
        sys.exit(65)
    log.info("serve ended: %s", outcome)
    sys.exit(69 if outcome == "skipped" else 0)
