import gzip
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from confluent_kafka import KafkaError, KafkaException

from streamagg import ingest
from streamagg.trade import Trade, parse_trade, serialize_trade

NOW = datetime(2026, 12, 12, 7, 40, tzinfo=UTC)
T0 = datetime(2026, 12, 12, 7, 32, tzinfo=UTC)


def match(
    product: str, trade_id: int, kind: str = "match", price: object = "1459.11000000"
) -> dict:
    return {
        "type": kind,
        "trade_id": trade_id,
        "maker_order_id": "a",
        "taker_order_id": "b",
        "side": "sell",
        "size": "0.00029176",
        "price": price,
        "product_id": product,
        "sequence": 50,
        "time": "2026-12-12T07:32:01.087168Z",
    }


def heartbeat(product: str, last_trade_id: int) -> dict:
    return {
        "type": "heartbeat",
        "sequence": 90,
        "last_trade_id": last_trade_id,
        "product_id": product,
        "time": "2026-12-12T07:32:02.000000Z",
    }


def trade(product: str, trade_id: int, src: str, at: datetime = T0) -> Trade:
    return Trade(
        product, trade_id, Decimal("2000.00"), Decimal("0.01000000"), at, NOW, src
    )


class Rest:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int, int]] = []

    def __call__(self, product: str, after_id: int, before_id: int) -> list[Trade]:
        self.calls.append((product, after_id, before_id))
        return [trade(product, i, "rest") for i in range(after_id + 1, before_id)]


def feed(
    messages: list[dict], pending: dict[str, int]
) -> tuple[list[tuple[str, int, str]], Rest]:
    batch: list[Trade] = []
    rest = Rest()
    for msg in messages:
        ingest.handle(msg, pending, batch, rest, NOW)
    return [(t.product_id, t.trade_id, t.src) for t in batch], rest


def test_cold_start_last_match_seeds_and_is_not_produced() -> None:
    out, rest = feed([match("BTC-USD", 100, "last_match"), match("BTC-USD", 101)], {})
    assert out == [("BTC-USD", 101, "ws")]
    assert rest.calls == []


def test_second_trade_of_an_open_batch_is_neither_refetched_nor_repeated() -> None:
    out, rest = feed(
        [match("BTC-USD", 101), match("BTC-USD", 102), match("BTC-USD", 102)],
        {"BTC-USD": 100},
    )
    assert out == [("BTC-USD", 101, "ws"), ("BTC-USD", 102, "ws")]
    assert rest.calls == []


def test_ids_at_or_below_the_committed_tail_are_skipped() -> None:
    out, _ = feed(
        [match("BTC-USD", 104), match("BTC-USD", 105), match("BTC-USD", 106)],
        {"BTC-USD": 105},
    )
    assert out == [("BTC-USD", 106, "ws")]


def test_match_gap_is_filled_from_rest_before_the_match() -> None:
    out, rest = feed([match("ETH-USD", 14)], {"ETH-USD": 10})
    assert rest.calls == [("ETH-USD", 10, 14)]
    assert out == [
        ("ETH-USD", 11, "rest"),
        ("ETH-USD", 12, "rest"),
        ("ETH-USD", 13, "rest"),
        ("ETH-USD", 14, "ws"),
    ]


def test_heartbeat_gap_is_filled_through_last_trade_id() -> None:
    out, rest = feed(
        [heartbeat("SOL-USD", 9), match("SOL-USD", 9), match("SOL-USD", 10)],
        {"SOL-USD": 7},
    )
    assert rest.calls == [("SOL-USD", 7, 10)]
    assert out == [
        ("SOL-USD", 8, "rest"),
        ("SOL-USD", 9, "rest"),
        ("SOL-USD", 10, "ws"),
    ]


def test_heartbeat_without_gap_or_before_seed_does_nothing() -> None:
    out, rest = feed([heartbeat("XRP-USD", 5), heartbeat("LTC-USD", 3)], {"XRP-USD": 5})
    assert out == []
    assert rest.calls == []


def test_last_match_after_restart_fills_the_gap_and_is_produced() -> None:
    out, rest = feed([match("BTC-USD", 103, "last_match")], {"BTC-USD": 100})
    assert rest.calls == [("BTC-USD", 100, 103)]
    assert out == [
        ("BTC-USD", 101, "rest"),
        ("BTC-USD", 102, "rest"),
        ("BTC-USD", 103, "ws"),
    ]


def test_ws_trade_keeps_coinbase_text_and_stamps_received_at() -> None:
    batch: list[Trade] = []
    ingest.handle(
        match("ETH-USD", 863066251), {"ETH-USD": 863066250}, batch, Rest(), NOW
    )
    assert batch == [
        Trade(
            "ETH-USD",
            863066251,
            Decimal("1459.11000000"),
            Decimal("0.00029176"),
            datetime(2026, 12, 12, 7, 32, 1, 87168, tzinfo=UTC),
            NOW,
            "ws",
        )
    ]
    assert '"price": "1459.11000000"' in serialize_trade(batch[0])


def test_error_message_stops_ingest() -> None:
    with pytest.raises(ingest.IngestError, match="ErrSlowConsume"):
        ingest.handle(
            {"type": "error", "message": "ErrSlowConsume"}, {}, [], Rest(), NOW
        )


def test_price_as_json_number_stops_ingest() -> None:
    with pytest.raises(ValueError, match="price"):
        ingest.handle(
            match("BTC-USD", 101, price=1.5), {"BTC-USD": 100}, [], Rest(), NOW
        )


def coinbase(
    ids: range, drop_first: set[int]
) -> tuple[httpx.Client, list[tuple[str, int, int]]]:
    seen: list[tuple[str, int, int]] = []

    def page(request: httpx.Request) -> httpx.Response:
        after, limit = (
            int(request.url.params["after"]),
            int(request.url.params["limit"]),
        )
        seen.append((request.url.path, after, limit))
        older = [
            i
            for i in reversed(ids)
            if i < after and not (len(seen) == 1 and i in drop_first)
        ]
        rows = [
            {
                "trade_id": i,
                "side": "buy",
                "size": "0.01000000",
                "price": "2000.00",
                "time": "2026-12-12T07:32:00.000001Z",
            }
            for i in older[:limit]
        ]
        return httpx.Response(200, json=rows)

    return httpx.Client(
        transport=httpx.MockTransport(page), base_url="http://rest"
    ), seen


@pytest.fixture(autouse=True)
def no_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ingest, "FILL_RETRY_S", 0.0)
    monkeypatch.setattr(ingest, "REST_PACE_S", 0.0)


def test_fill_pages_newest_first_and_returns_ascending_exact_range() -> None:
    client, seen = coinbase(range(1, 2501), set())
    got = ingest.fetch(client, "BTC-USD", 1000, 2101)
    assert seen == [
        ("/products/BTC-USD/trades", 2101, 1000),
        ("/products/BTC-USD/trades", 1101, 100),
    ]
    assert [t.trade_id for t in got] == list(range(1001, 2101))
    assert {t.src for t in got} == {"rest"}
    assert got[0].received_at.tzinfo is not None


def test_fill_retries_a_short_answer() -> None:
    client, seen = coinbase(range(1, 20), {5})
    got = ingest.fetch(client, "ETH-USD", 2, 8)
    assert [t.trade_id for t in got] == [3, 4, 5, 6, 7]
    assert len(seen) == 2


def test_fill_that_stays_short_stops_ingest() -> None:
    client, seen = coinbase(range(1, 5), set())
    with pytest.raises(ingest.IngestError, match="SOL-USD"):
        ingest.fetch(client, "SOL-USD", 2, 8)
    assert len(seen) == ingest.FILL_ATTEMPTS


class FakeProducer:
    def __init__(self, fail_commit: bool = False) -> None:
        self.fail_commit = fail_commit
        self.calls: list[tuple] = []

    def begin_transaction(self) -> None:
        self.calls.append(("begin",))

    def produce(self, topic: str, **kwargs: object) -> None:
        self.calls.append(("produce", topic, kwargs))

    def commit_transaction(self) -> None:
        if self.fail_commit:
            raise KafkaException(KafkaError(KafkaError._FENCED))
        self.calls.append(("commit",))


def test_commit_writes_frozen_partition_event_time_then_capture(tmp_path: Path) -> None:
    at = datetime(2026, 12, 12, 7, 32, 1, 87168, tzinfo=UTC)
    batch = [
        trade("DOGE-USD", 7, "ws", at),
        trade("LTC-USD", 3, "rest", at + timedelta(seconds=1)),
    ]
    producer = FakeProducer()
    capture = tmp_path / "c.jsonl.gz"
    ingest.commit(producer, "t", list(batch), capture)
    ms = int(datetime(2026, 12, 12, 7, 32, 1, tzinfo=UTC).timestamp()) * 1000 + 87
    assert [c[0] for c in producer.calls] == ["begin", "produce", "produce", "commit"]
    sent = [c[2] for c in producer.calls[1:3]]
    assert [(k["key"], k["partition"], k["timestamp"]) for k in sent] == [
        ("DOGE-USD", 4, ms),
        ("LTC-USD", 5, ms + 1000),
    ]
    assert [parse_trade(k["value"]) for k in sent] == batch
    assert [
        parse_trade(line)
        for line in gzip.decompress(capture.read_bytes()).decode().splitlines()
    ] == batch


def test_failed_commit_raises_and_captures_nothing(tmp_path: Path) -> None:
    capture = tmp_path / "c.jsonl.gz"
    with pytest.raises(KafkaException):
        ingest.commit(
            FakeProducer(fail_commit=True), "t", [trade("BTC-USD", 1, "ws")], capture
        )
    assert not capture.exists()


def test_a_batch_over_the_transaction_cap_commits_in_chunks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ingest, "TXN_MAX", 2)
    producer = FakeProducer()
    batch = [trade("BTC-USD", i, "rest") for i in (1, 2, 3)]
    ingest.commit(producer, "t", list(batch), tmp_path / "c.jsonl.gz")
    assert [c[0] for c in producer.calls] == [
        "begin",
        "produce",
        "produce",
        "commit",
        "begin",
        "produce",
        "commit",
    ]


def test_replay_schedule_holds_a_product_back_in_event_time() -> None:
    btc1 = trade("BTC-USD", 1, "ws", T0)
    doge = trade("DOGE-USD", 7, "ws", T0 + timedelta(seconds=0.1))
    btc2 = trade("BTC-USD", 2, "ws", T0 + timedelta(seconds=0.2))
    btc3 = trade("BTC-USD", 3, "ws", T0 + timedelta(seconds=0.5))
    got = ingest.schedule([btc1, doge, btc2, btc3], {"DOGE-USD": 0.3})
    assert [t for _, t in got] == [btc1, btc2, doge, btc3]
    assert [due for due, _ in got] == pytest.approx([0.0, 0.2, 0.4, 0.5])


@pytest.mark.parametrize(
    "argv",
    [
        ["replay", "--file", "x.jsonl.gz", "--hold", "DOGE-USD"],
        ["replay", "--file", "x.jsonl.gz", "--hold", "FOO-USD=5"],
        ["replay", "--file", "x.jsonl.gz", "--hold", "DOGE-USD=nan"],
        ["replay", "--hold", "DOGE-USD=5"],
    ],
)
def test_bad_replay_arguments_exit_2(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exit_:
        ingest.main(argv)
    assert exit_.value.code == 2


def test_unknown_product_in_env_exits_2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PRODUCTS", "BTC-USD,FOO-USD")
    with pytest.raises(SystemExit) as exit_:
        ingest.main(["live"])
    assert exit_.value.code == 2


def reported(messages: list[dict], pending: dict[str, int]) -> list[tuple]:
    seen: list[tuple] = []
    for msg in messages:
        ingest.handle(
            msg, pending, [], Rest(), NOW, report=lambda *args: seen.append(args)
        )
    return seen


def test_each_heartbeat_reports_the_gap_before_the_fill_and_zero_when_none() -> None:
    got = reported([heartbeat("SOL-USD", 10), heartbeat("SOL-USD", 10)], {"SOL-USD": 7})
    assert got == [
        ("ingest_gap", 3.0, {"product_id": "SOL-USD"}),
        ("ingest_gap", 0.0, {"product_id": "SOL-USD"}),
    ]


def test_heartbeat_before_the_product_is_seeded_and_matches_report_nothing() -> None:
    assert reported([heartbeat("LTC-USD", 3), match("LTC-USD", 4)], {}) == []


def test_heartbeat_age_is_seconds_since_the_last_heartbeat_with_start_as_the_floor() -> (
    None
):
    seen = {"BTC-USD": 100.0}
    assert ingest.heartbeat_ages(
        seen, ("BTC-USD", "ETH-USD"), now=112.5, started=90.0
    ) == {
        "BTC-USD": 12.5,
        "ETH-USD": 22.5,
    }


def test_reporter_never_raises_when_postgres_is_down_and_retries_on_the_next_call(
    caplog,
) -> None:
    from streamagg.ingest import _reporter

    report = _reporter("postgresql://streamagg@127.0.0.1:1/none")
    report("ingest_gap", 1.0, {"product_id": "BTC-USD"})
    report("ingest_gap", 2.0, {"product_id": "BTC-USD"})
    assert [
        r.message.split()[0] for r in caplog.records if "metric_failed" in r.message
    ] == ["metric_failed"] * 2
