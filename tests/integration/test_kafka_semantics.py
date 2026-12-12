import secrets
import time

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from tests.integration.conftest import BOOTSTRAP


def committed_values(topic: str) -> list[bytes]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"probe-{secrets.token_hex(4)}",
            "isolation.level": "read_committed",
            "enable.auto.commit": False,
        }
    )
    consumer.assign([TopicPartition(topic, 0, 0)])
    values = []
    while msgs := consumer.consume(100, 3):
        values += [m.value() for m in msgs if not m.error()]
    consumer.close()
    return values


def open_transaction(txn_id: str, topic: str, value: bytes, timeout_ms: int = 60000) -> Producer:
    producer = Producer(
        {"bootstrap.servers": BOOTSTRAP, "transactional.id": txn_id, "transaction.timeout.ms": timeout_ms}
    )
    producer.init_transactions(10)
    producer.begin_transaction()
    producer.produce(topic, value, partition=0)
    producer.flush(10)
    return producer


def test_a_new_producer_with_the_same_transactional_id_fences_the_zombie(kafka_topics):
    topic = kafka_topics(["agg"])["agg"]
    txn_id = f"test-fence-{secrets.token_hex(4)}"
    zombie = open_transaction(txn_id, topic, b"zombie")

    successor = Producer({"bootstrap.servers": BOOTSTRAP, "transactional.id": txn_id})
    successor.init_transactions(10)
    successor.begin_transaction()
    successor.produce(topic, b"successor", partition=0)
    successor.commit_transaction(10)

    with pytest.raises(KafkaException):
        zombie.commit_transaction(10)
    assert committed_values(topic) == [b"successor"]


def test_the_broker_aborts_a_transaction_left_open_past_its_timeout(kafka_topics):
    topic = kafka_topics(["agg"])["agg"]
    stalled = open_transaction(f"test-timeout-{secrets.token_hex(4)}", topic, b"pre-committed", timeout_ms=3000)

    time.sleep(15)

    with pytest.raises(KafkaException):
        stalled.commit_transaction(10)
    assert committed_values(topic) == []
