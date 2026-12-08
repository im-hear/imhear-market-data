"""Bounded Kafka operations with explicit delivery and offset acknowledgements."""

import os
import re
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from imhear_market_data.settings import DATASET_PATTERN
from imhear_market_data.storage import store_tick
from imhear_market_data.ticks import Tick


def broker_config() -> dict:
    return {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")}


def topic(dataset: str) -> str:
    # Validate namespace even when no trades have arrived yet.
    if not re.fullmatch(DATASET_PATTERN, dataset):
        raise ValueError("Invalid dataset")
    return f"imhear.{dataset}.ticks.v1"


def ensure_topics(dataset: str) -> None:
    admin = AdminClient(broker_config())
    for future in admin.create_topics(
        [NewTopic(name, num_partitions=3, replication_factor=1) for name in [topic(dataset)]],
        request_timeout=20,
    ).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


class DeliveryError(RuntimeError):
    """Delivery was not fully acknowledged; durable callers must retain their outbox."""

    def __init__(self, message, *, retryable=True):
        super().__init__(message)
        self.retryable = retryable


class Sender:
    def __init__(self, topic: str):
        self.topic = topic
        self.producer = Producer(
            {
                **broker_config(),
                "enable.idempotence": True,
                "acks": "all",
                "delivery.timeout.ms": 30000,
                "queue.buffering.max.messages": 1000,
                "queue.buffering.max.kbytes": 16384,
            }
        )

    def send_many(self, messages: list[tuple[str, bytes]]) -> None:
        errors = []

        def delivered(error, message):
            if error:
                errors.append(error)

        for key, value in messages:
            self.producer.produce(self.topic, key=key, value=value, on_delivery=delivered)
        remaining = self.producer.flush(35)
        if remaining or errors:
            permanent = {
                KafkaError.TOPIC_AUTHORIZATION_FAILED,
                KafkaError.CLUSTER_AUTHORIZATION_FAILED,
                KafkaError.SASL_AUTHENTICATION_FAILED,
                KafkaError._AUTHENTICATION,
            }
            raise DeliveryError(
                "Kafka delivery failed; replay captured input before continuing",
                retryable=not any(error.fatal() or error.code() in permanent for error in errors),
            )

    def send(self, key: str, value: bytes) -> None:
        self.send_many([(key, value)])


def consumer(dataset: str, group: str) -> Consumer:
    result = Consumer(
        {
            **broker_config(),
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 3000,
            "queued.max.messages.kbytes": 16384,
        }
    )
    result.subscribe([topic(dataset)])
    return result


def consume_one(client, connection, dataset, wait=1.0) -> dict:
    message = client.poll(wait)
    if message is None:
        return {"input": 0}
    if message.error():
        raise KafkaException(message.error())
    started = time.perf_counter()
    trade = Tick.from_wire(message.value())
    if trade.dataset != dataset or message.key() != trade.symbol.encode():
        raise ValueError("Kafka key or dataset conflicts with trade")
    parse_ms = (time.perf_counter() - started) * 1000
    started = time.perf_counter()
    inserted = store_tick(connection, trade)
    db_ms = (time.perf_counter() - started) * 1000
    stored_at = time.time()
    offset_started = time.perf_counter()
    # A commit failure is fatal to this consumer. Restart from the broker offset;
    # MySQL uniqueness makes any already persisted message safe to receive again.
    client.commit(message=message, asynchronous=False)
    return {
        "input": 1,
        "inserted": inserted,
        "duplicates": 1 - inserted,
        "parseMs": parse_ms,
        "dbMs": db_ms,
        "receivedToStoredMs": max(0, stored_at * 1000 - trade.received_at.timestamp() * 1000),
        "offsetCommitMs": (time.perf_counter() - offset_started) * 1000,
    }
