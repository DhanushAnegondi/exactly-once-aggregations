import gzip
import json
import secrets
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import ServerConnection, serve

from streamagg import ingest
from streamagg.trade import Trade, parse_trade, serialize_trade

BOOTSTRAP = "localhost:9092"
NOW = datetime(2026, 12, 12, 7, 40, tzinfo=UTC)


def at(trade_id: int) -> str:
    return f"2026-12-12T07:32:{trade_id % 60:02d}.{trade_id:06d}Z"


def ms(trade_id: int) -> int:
    return int(datetime(2026, 12, 12, 7, 32, trade_id % 60, tzinfo=UTC).timestamp()) * 1000 + trade_id // 1000


def match(product: str, trade_id: int, kind: str = "match") -> dict:
    return {
        "type": kind,
        "trade_id": trade_id,
        "maker_order_id": "a",
        "taker_order_id": "b",
        "side": "buy",
        "size": "0.10000000",
        "price": "100.50",
        "product_id": product,
        "sequence": 1,
        "time": at(trade_id),
    }


def heartbeat(product: str, last_trade_id: int) -> dict:
    return {"type": "heartbeat", "sequence": 2, "last_trade_id": last_trade_id, "product_id": product, "time": at(0)}


@contextmanager
def fake_ws(messages: list[dict], subscribed: list[dict]) -> Iterator[str]:
    def session(ws: ServerConnection) -> None:
        subscribed.append(json.loads(ws.recv()))
        for msg in messages:
            ws.send(json.dumps(msg))

    with serve(session, "127.0.0.1", 0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield f"ws://127.0.0.1:{server.socket.getsockname()[1]}"
        server.shutdown()


@contextmanager
def fake_rest(ids: range, drop_first: set[int]) -> Iterator[str]:
    calls: list[int] = []

    class Page(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlparse(self.path)
            query = parse_qs(url.query)
            after, limit = int(query["after"][0]), int(query["limit"][0])
            calls.append(after)
            older = [i for i in reversed(ids) if i < after and not (len(calls) == 1 and i in drop_first)]
            body = json.dumps(
                [
                    {"trade_id": i, "side": "buy", "size": "0.20000000", "price": "100.25", "time": at(i)}
                    for i in older[:limit]
                ]
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Page)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def committed(topic: str, partition: int) -> list[tuple[str, int, str, int]]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "test-reader",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "enable.partition.eof": True,
        }
    )
    consumer.assign([TopicPartition(topic, partition, OFFSET_BEGINNING)])
    out = []
    while (msg := consumer.poll(10)) is not None and msg.error() is None:
        t = parse_trade(msg.value())
        assert msg.key() == t.product_id.encode()
        out.append((t.product_id, t.trade_id, t.src, msg.timestamp()[1]))
    consumer.close()
    assert msg is not None and msg.error().code() == KafkaError._PARTITION_EOF
    return out


@pytest.fixture
def make_feed(
    kafka_topics: Callable[..., dict[str, str]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Callable[..., ingest.Feed]:
    monkeypatch.setattr(ingest, "FILL_RETRY_S", 0.0)
    topic = kafka_topics(["trades"], partitions=6)["trades"]
    txn_id = f"test-ingest-{secrets.token_hex(4)}"

    def make(ws_url: str = "ws://unused", rest_url: str = "http://unused") -> ingest.Feed:
        return ingest.Feed(BOOTSTRAP, topic, txn_id, ("BTC-USD", "ETH-USD"), ws_url, rest_url, tmp_path)

    return make


FIRST_RUN = [
    {"type": "subscriptions", "channels": []},
    match("BTC-USD", 100, "last_match"),
    match("BTC-USD", 101),
    match("ETH-USD", 50, "last_match"),
    match("BTC-USD", 104),
    heartbeat("BTC-USD", 105),
    match("BTC-USD", 105),
    match("ETH-USD", 51),
    match("BTC-USD", 101),
]


def run_live(feed: Callable[..., ingest.Feed], messages: list[dict]) -> list[dict]:
    subscribed: list[dict] = []
    with (
        fake_ws(messages, subscribed) as ws_url,
        fake_rest(range(90, 120), {103}) as rest_url,
        pytest.raises(ConnectionClosed),
    ):
        ingest.live(feed(ws_url, rest_url))
    return subscribed


def test_live_fills_gaps_skips_repeats_and_captures(make_feed: Callable[..., ingest.Feed], tmp_path: Path) -> None:
    subscribed = run_live(make_feed, FIRST_RUN)
    feed = make_feed()
    assert subscribed == [
        {"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD"], "channels": ["matches", "heartbeat"]}
    ]
    assert committed(feed.topic, 0) == [
        ("BTC-USD", 101, "ws", ms(101)),
        ("BTC-USD", 102, "rest", ms(102)),
        ("BTC-USD", 103, "rest", ms(103)),
        ("BTC-USD", 104, "ws", ms(104)),
        ("BTC-USD", 105, "rest", ms(105)),
    ]
    assert committed(feed.topic, 1) == [("ETH-USD", 51, "ws", ms(51))]
    assert [committed(feed.topic, p) for p in (2, 3, 4, 5)] == [[], [], [], []]
    [capture] = tmp_path.glob("*.jsonl.gz")
    lines = [parse_trade(line) for line in gzip.decompress(capture.read_bytes()).decode().splitlines()]
    assert [(t.product_id, t.trade_id) for t in lines] == [
        ("BTC-USD", 101),
        ("BTC-USD", 102),
        ("BTC-USD", 103),
        ("BTC-USD", 104),
        ("BTC-USD", 105),
        ("ETH-USD", 51),
    ]


def test_restart_aborts_the_dead_transaction_and_resumes_contiguous(make_feed: Callable[..., ingest.Feed]) -> None:
    run_live(make_feed, FIRST_RUN)
    feed = make_feed()
    zombie = Producer({"bootstrap.servers": BOOTSTRAP, "transactional.id": feed.transactional_id})
    zombie.init_transactions()
    zombie.begin_transaction()
    for i in range(106, 206):
        zombie.produce(
            feed.topic,
            key="BTC-USD",
            value=serialize_trade(Trade("BTC-USD", i, Decimal(1), Decimal(1), NOW, NOW, "ws")),
            partition=0,
        )
    zombie.flush()

    run_live(make_feed, [match("BTC-USD", 107, "last_match"), match("ETH-USD", 52)])

    btc = committed(feed.topic, 0)
    assert [(p, i, s) for p, i, s, _ in btc] == [
        ("BTC-USD", 101, "ws"),
        ("BTC-USD", 102, "rest"),
        ("BTC-USD", 103, "rest"),
        ("BTC-USD", 104, "ws"),
        ("BTC-USD", 105, "rest"),
        ("BTC-USD", 106, "rest"),
        ("BTC-USD", 107, "ws"),
    ]
    assert [i for _, i, _, _ in committed(feed.topic, 1)] == [51, 52]
    with pytest.raises(KafkaException):
        zombie.begin_transaction()
        zombie.produce(feed.topic, value=b"x", partition=0)
        zombie.commit_transaction()


def test_fenced_producer_commit_raises(make_feed: Callable[..., ingest.Feed]) -> None:
    feed = make_feed()
    old, _ = ingest.start(feed)
    ingest.start(feed)
    with pytest.raises(KafkaException):
        ingest.commit(old, feed.topic, [Trade("BTC-USD", 1, Decimal(1), Decimal(1), NOW, NOW, "ws")], None)
    assert committed(feed.topic, 0) == []


def write_capture(path: Path, trades: list[Trade]) -> Path:
    with gzip.open(path, "wt") as f:
        f.writelines(serialize_trade(t) + "\n" for t in trades)
    return path


def capture_trade(product: str, trade_id: int, second: float) -> Trade:
    time = datetime(2026, 12, 12, 7, 32, tzinfo=UTC).replace(microsecond=int(second * 1_000_000))
    return Trade(product, trade_id, Decimal("100.50"), Decimal("0.10000000"), time, NOW, "ws")


def test_replay_writes_the_capture_as_src_replay(make_feed: Callable[..., ingest.Feed], tmp_path: Path) -> None:
    feed = make_feed()
    path = write_capture(
        tmp_path / "cap.jsonl.gz",
        [
            capture_trade("BTC-USD", 1, 0.0),
            capture_trade("DOGE-USD", 7, 0.1),
            capture_trade("BTC-USD", 2, 0.2),
        ],
    )
    base = int(datetime(2026, 12, 12, 7, 32, tzinfo=UTC).timestamp()) * 1000
    ingest.replay(feed, path, {"DOGE-USD": 0.3})
    assert committed(feed.topic, 0) == [("BTC-USD", 1, "replay", base), ("BTC-USD", 2, "replay", base + 200)]
    assert committed(feed.topic, 4) == [("DOGE-USD", 7, "replay", base + 100)]


def test_replay_refuses_a_non_empty_topic(make_feed: Callable[..., ingest.Feed], tmp_path: Path) -> None:
    feed = make_feed()
    producer, _ = ingest.start(feed)
    ingest.commit(producer, feed.topic, [capture_trade("ETH-USD", 9, 0.0)], None)
    path = write_capture(tmp_path / "cap.jsonl.gz", [capture_trade("BTC-USD", 1, 0.0)])
    with pytest.raises(ingest.IngestError, match="not empty"):
        ingest.replay(feed, path, {})
    assert committed(feed.topic, 0) == []


def test_replay_refuses_a_capture_with_an_id_gap(make_feed: Callable[..., ingest.Feed], tmp_path: Path) -> None:
    feed = make_feed()
    path = write_capture(
        tmp_path / "cap.jsonl.gz", [capture_trade("BTC-USD", 1, 0.0), capture_trade("BTC-USD", 3, 0.1)]
    )
    with pytest.raises(ingest.IngestError, match="BTC-USD"):
        ingest.replay(feed, path, {})
    assert committed(feed.topic, 0) == []
