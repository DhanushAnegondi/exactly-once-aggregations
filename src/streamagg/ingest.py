import argparse
import gzip
import json
import logging
import math
import os
import signal
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import partial
from itertools import batched, groupby
from pathlib import Path
from time import monotonic, sleep
from typing import Any

import httpx
import psycopg
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

from obskit.alert import Obs, PgStore
from obskit.checks import heartbeat_gap
from streamagg.trade import (
    PRODUCT_PARTITION,
    Trade,
    parse_trade,
    serialize_trade,
    timestamp_ms,
)

TOPIC = "trades"
TRANSACTIONAL_ID = "streamagg-ingest"
BATCH_S = 0.25
TXN_MAX = 50_000
FILL_ATTEMPTS = 5
FILL_RETRY_S = 1.0
REST_PAGE = 1000
REST_PACE_S = 0.125
TAIL_STEP = 64
READ_TIMEOUT_S = 10.0
BOUNDS_ATTEMPTS = 5

log = logging.getLogger("streamagg.ingest")

Fill = Callable[[str, int, int], list[Trade]]
Report = Callable[[str, float, Mapping[str, str]], None]


def no_report(name: str, value: float, labels: Mapping[str, str]) -> None:
    pass


class IngestError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class Feed:
    bootstrap: str
    topic: str
    transactional_id: str
    products: tuple[str, ...]
    ws_url: str
    rest_url: str
    capture_dir: Path
    report: Report = no_report


def to_trade(
    row: dict[str, Any], product_id: str, src: str, received_at: datetime
) -> Trade:
    return parse_trade(
        json.dumps(
            {
                "product_id": product_id,
                "trade_id": row["trade_id"],
                "price": row["price"],
                "size": row["size"],
                "time": row["time"],
                "received_at": f"{received_at:%Y-%m-%dT%H:%M:%S.%fZ}",
                "src": src,
            }
        )
    )


def handle(
    msg: dict[str, Any],
    pending_max_id: dict[str, int],
    batch: list[Trade],
    fill: Fill,
    received_at: datetime,
    report: Report = no_report,
) -> None:
    kind = msg.get("type")
    if kind == "error":
        raise IngestError(
            f"coinbase error: {msg.get('message')} {msg.get('reason', '')}"
        )
    if kind not in ("last_match", "match", "heartbeat"):
        return
    product = msg["product_id"]
    if kind == "heartbeat":
        last = pending_max_id.get(product)
        if last is None:
            return
        report(
            "ingest_gap",
            float(heartbeat_gap(msg["last_trade_id"], last)),
            {"product_id": product},
        )
        if msg["last_trade_id"] > last:
            batch.extend(fill(product, last, msg["last_trade_id"] + 1))
            pending_max_id[product] = msg["last_trade_id"]
        return
    trade_id = msg["trade_id"]
    if product not in pending_max_id:
        if kind == "last_match":
            pending_max_id[product] = trade_id
            return
        pending_max_id[product] = trade_id - 1
    last = pending_max_id[product]
    if trade_id <= last:
        return
    if trade_id > last + 1:
        batch.extend(fill(product, last, trade_id))
    batch.append(to_trade(msg, product, "ws", received_at))
    pending_max_id[product] = trade_id


def _pages(
    rest: httpx.Client, product_id: str, after_id: int, before_id: int
) -> dict[int, Trade]:
    found: dict[int, Trade] = {}
    cursor = before_id
    while cursor > after_id + 1:
        response = rest.get(
            f"/products/{product_id}/trades",
            params={"after": cursor, "limit": min(REST_PAGE, cursor - after_id - 1)},
        )
        response.raise_for_status()
        page = response.json()
        oldest = min((row["trade_id"] for row in page), default=cursor)
        if oldest >= cursor:
            break
        received_at = datetime.now(UTC)
        for row in page:
            if after_id < row["trade_id"] < before_id:
                found[row["trade_id"]] = to_trade(row, product_id, "rest", received_at)
        cursor = oldest
        sleep(REST_PACE_S)
    return found


def fetch(
    rest: httpx.Client, product_id: str, after_id: int, before_id: int
) -> list[Trade]:
    want = list(range(after_id + 1, before_id))
    for attempt in range(1, FILL_ATTEMPTS + 1):
        try:
            found = _pages(rest, product_id, after_id, before_id)
        except httpx.HTTPError as e:
            log.warning(
                "fill %s (%d, %d) attempt %d: %s",
                product_id,
                after_id,
                before_id,
                attempt,
                e,
            )
            found = {}
        if sorted(found) == want:
            log.info(
                "fill %s (%d, %d): %d trades",
                product_id,
                after_id,
                before_id,
                len(want),
            )
            return [found[i] for i in want]
        sleep(FILL_RETRY_S)
    raise IngestError(
        f"fill {product_id} ({after_id}, {before_id}): REST never returned all {len(want)} ids"
    )


def commit(
    producer: Producer, topic: str, batch: list[Trade], capture: Path | None
) -> None:
    for chunk in batched(batch, TXN_MAX):
        producer.begin_transaction()
        for t in chunk:
            producer.produce(
                topic,
                key=t.product_id,
                value=serialize_trade(t),
                partition=PRODUCT_PARTITION[t.product_id],
                timestamp=timestamp_ms(t),
            )
        producer.commit_transaction()
        if capture is not None:
            with gzip.open(capture, "at") as f:
                f.writelines(serialize_trade(t) + "\n" for t in chunk)
    batch.clear()


def _consumer(feed: Feed) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": feed.bootstrap,
            "group.id": f"{feed.transactional_id}-tail",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "enable.partition.eof": True,
        }
    )


def _to_end(consumer: Consumer) -> Iterator[Message]:
    while True:
        msg = consumer.poll(READ_TIMEOUT_S)
        if msg is None:
            raise IngestError("tail read timed out before the partition end")
        err = msg.error()
        if err is None:
            yield msg
        elif err.code() == KafkaError._PARTITION_EOF:
            return
        else:
            raise KafkaException(err)


def _bounds(consumer: Consumer, topic: str, partition: int) -> tuple[int, int]:
    attempt = 1
    while True:
        try:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=READ_TIMEOUT_S, cached=False
            )
            return int(low), int(high)
        except KafkaException as e:
            if attempt == BOUNDS_ATTEMPTS:
                raise
            log.warning("offsets of %s/%d attempt %d: %s", topic, partition, attempt, e)
            attempt += 1
            sleep(1.0)


def tail_ids(feed: Feed) -> dict[str, int]:
    consumer = _consumer(feed)
    found: dict[str, int] = {}
    try:
        for product in feed.products:
            partition = PRODUCT_PARTITION[product]
            low, start = _bounds(consumer, feed.topic, partition)
            step = TAIL_STEP
            while product not in found and start > low:
                start, step = max(low, start - step), step * 2
                consumer.assign([TopicPartition(feed.topic, partition, start)])
                for msg in _to_end(consumer):
                    found[product] = parse_trade(msg.value()).trade_id
    finally:
        consumer.close()
    return found


def start(feed: Feed) -> tuple[Producer, dict[str, int]]:
    producer = Producer(
        {
            "bootstrap.servers": feed.bootstrap,
            "transactional.id": feed.transactional_id,
            "enable.idempotence": True,
            "acks": "all",
            "transaction.timeout.ms": 60000,
        }
    )
    producer.init_transactions()
    max_id = tail_ids(feed)
    log.info("start %s: committed tail %s", feed.topic, max_id)
    return producer, max_id


def heartbeat_ages(
    seen: Mapping[str, float], products: tuple[str, ...], now: float, started: float
) -> dict[str, float]:
    return {p: now - seen.get(p, started) for p in products}


def _reporter(dsn: str) -> Report:
    obs: Obs | None = None

    def report(name: str, value: float, labels: Mapping[str, str]) -> None:
        nonlocal obs
        try:
            if obs is None:
                conn = psycopg.connect(
                    dsn,
                    autocommit=True,
                    connect_timeout=2,
                    options="-c statement_timeout=1000",
                )
                obs = Obs(PgStore(conn), lambda: datetime.now(UTC))
            obs.metric(name, value, labels)
        except psycopg.Error as e:
            obs = None
            log.warning("metric_failed name=%s error=%s", name, type(e).__name__)

    return report


def live(feed: Feed) -> None:
    producer, pending_max_id = start(feed)
    feed.capture_dir.mkdir(parents=True, exist_ok=True)
    capture = feed.capture_dir / f"trades-{datetime.now(UTC):%Y%m%dT%H%M%SZ}.jsonl.gz"
    batch: list[Trade] = []
    with (
        httpx.Client(base_url=feed.rest_url, timeout=10) as rest,
        connect(feed.ws_url) as ws,
    ):
        fill = partial(fetch, rest)
        ws.send(
            json.dumps(
                {
                    "type": "subscribe",
                    "product_ids": list(feed.products),
                    "channels": ["matches", "heartbeat"],
                }
            )
        )
        started = monotonic()
        deadline = started + BATCH_S
        heartbeat_seen: dict[str, float] = {}
        while True:
            try:
                raw = ws.recv(timeout=max(0.0, deadline - monotonic()))
            except TimeoutError:
                raw = None
            except ConnectionClosed:
                if batch:
                    commit(producer, feed.topic, batch, capture)
                raise
            if raw is not None:
                msg = json.loads(raw)
                if msg.get("type") == "heartbeat":
                    heartbeat_seen[msg["product_id"]] = monotonic()
                handle(msg, pending_max_id, batch, fill, datetime.now(UTC), feed.report)
            if monotonic() >= deadline:
                for product, age in heartbeat_ages(
                    heartbeat_seen, feed.products, monotonic(), started
                ).items():
                    feed.report("ingest_heartbeat_age_s", age, {"product_id": product})
                if batch:
                    commit(producer, feed.topic, batch, capture)
                deadline = monotonic() + BATCH_S


def schedule(trades: list[Trade], hold: dict[str, float]) -> list[tuple[float, Trade]]:
    base = min(t.time for t in trades)
    product_due: dict[str, float] = {}
    out = []
    for t in sorted(trades, key=lambda t: (t.product_id, t.trade_id)):
        due = (t.time - base).total_seconds() + hold.get(t.product_id, 0.0)
        product_due[t.product_id] = max(product_due.get(t.product_id, due), due)
        out.append((product_due[t.product_id], t))
    return sorted(out, key=lambda d: d[0])


def replay(feed: Feed, path: Path, hold: dict[str, float]) -> None:
    with gzip.open(path, "rt") as f:
        trades = [parse_trade(line) for line in f]
    if not trades:
        raise IngestError(f"capture {path} is empty")
    for product, group in groupby(
        sorted(trades, key=lambda t: (t.product_id, t.trade_id)), lambda t: t.product_id
    ):
        ids = [t.trade_id for t in group]
        if ids != list(range(ids[0], ids[0] + len(ids))):
            raise IngestError(f"capture {path}: {product} ids are not contiguous")
    consumer = _consumer(feed)
    try:
        for partition in PRODUCT_PARTITION.values():
            low, high = _bounds(consumer, feed.topic, partition)
            if high > low:
                raise IngestError(
                    f"refusing replay: {feed.topic} partition {partition} is not empty"
                )
    finally:
        consumer.close()
    producer, _ = start(feed)
    began = monotonic()
    for bucket, items in groupby(
        schedule(trades, hold), lambda d: int(d[0] // BATCH_S)
    ):
        due = [t for _, t in items]
        sleep(max(0.0, began + (bucket + 1) * BATCH_S - monotonic()))
        batch = [replace(t, src="replay", received_at=datetime.now(UTC)) for t in due]
        commit(producer, feed.topic, batch, None)
    log.info("replayed %d trades from %s", len(trades), path)


def _hold(text: str) -> tuple[str, float]:
    product, _, seconds = text.partition("=")
    try:
        hold = float(seconds)
    except ValueError:
        hold = -1.0
    if product not in PRODUCT_PARTITION or not 0 <= hold < math.inf:
        raise argparse.ArgumentTypeError(
            f"expected PRODUCT=SECONDS, a known product and seconds >= 0, got {text!r}"
        )
    return product, hold


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="streamagg-ingest")
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("live")
    replay_args = modes.add_parser("replay")
    replay_args.add_argument("--file", type=Path, required=True)
    replay_args.add_argument("--hold", type=_hold, action="append", default=[])
    args = parser.parse_args(argv)
    products = tuple(os.environ.get("PRODUCTS", ",".join(PRODUCT_PARTITION)).split(","))
    if unknown := set(products) - PRODUCT_PARTITION.keys():
        parser.error(f"PRODUCTS has unknown products {sorted(unknown)}")
    feed = Feed(
        bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        topic=TOPIC,
        transactional_id=TRANSACTIONAL_ID,
        products=products,
        ws_url=os.environ.get("COINBASE_WS_URL", "wss://ws-feed.exchange.coinbase.com"),
        rest_url=os.environ.get(
            "COINBASE_REST_URL", "https://api.exchange.coinbase.com"
        ),
        capture_dir=Path(os.environ.get("CAPTURE_DIR", "data/capture")),
    )
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    if args.mode == "live":
        dsn = os.environ.get(
            "PG_DSN", "postgresql://streamagg@localhost:5432/streamagg"
        )
        live(replace(feed, report=_reporter(dsn)))
    else:
        replay(feed, args.file, dict(args.hold))
