"""Bounded Kafka operations with explicit delivery and offset acknowledgements."""

import json
import os
import re
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from imhear_market_data.storage import crash_at, store_batch
from imhear_market_data.ticks import Tick


def broker_config() -> dict:
    return {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")}


def topics(dataset: str) -> tuple[str, str]:
    # Validate namespace even when no trades have arrived yet.
    if not re.fullmatch(r"live-(paper|real)|replay-[a-z0-9_-]{1,48}", dataset):
        raise ValueError("Invalid dataset")
    return f"imhear.{dataset}.ticks.v1", f"imhear.{dataset}.bars.v1"


def ensure_topics(dataset: str) -> None:
    admin = AdminClient(broker_config())
    for future in admin.create_topics(
        [NewTopic(name, num_partitions=3, replication_factor=1) for name in topics(dataset)],
        request_timeout=20,
    ).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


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
                errors.append(error.code())

        for key, value in messages:
            self.producer.produce(self.topic, key=key, value=value, on_delivery=delivered)
        remaining = self.producer.flush(35)
        if remaining or errors:
            raise RuntimeError("Kafka delivery failed; replay captured input before continuing")

    def send(self, key: str, value: bytes) -> None:
        self.send_many([(key, value)])


def consumer(dataset: str, group: str, kind: int = 0) -> Consumer:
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
    result.subscribe([topics(dataset)[kind]])
    return result


def consume_batch(client, connection, dataset, batch_size, wait, failpoint=None) -> dict:
    messages = client.consume(num_messages=batch_size, timeout=wait)
    if not messages:
        return {"input": 0}
    parse_started = time.perf_counter()
    trades = []
    for message in messages:
        if message.error():
            raise KafkaException(message.error())
        trade = Tick.from_wire(message.value())
        if trade.dataset != dataset or message.key() != trade.symbol.encode():
            raise ValueError("Kafka key or dataset conflicts with trade")
        trades.append(trade)
    parse_ms = (time.perf_counter() - parse_started) * 1000
    started = time.perf_counter()
    inserted = store_batch(connection, trades, failpoint)
    db_ms = (time.perf_counter() - started) * 1000
    committed_at_ms = time.time() * 1000
    lags = [
        max(0, committed_at_ms - message.timestamp()[1])
        for message in messages
        if message.timestamp()[1] > 0
    ]
    # consume() returned a contiguous prefix per assigned partition. Explicitly store
    # only these processed positions after the MySQL transaction succeeds.
    for message in messages:
        client.store_offsets(message=message)
    client.commit(asynchronous=False)
    crash_at("after-offset-commit", failpoint)
    return {
        "input": len(trades),
        "inserted": inserted,
        "duplicates": len(trades) - inserted,
        "parseMs": parse_ms,
        "dbMs": db_ms,
        "kafkaToDbMs": lags,
    }


def consume_loop(client, connection, dataset, batch_size, wait, max_batches, failpoint, metrics):
    batches = 0
    try:
        while max_batches == 0 or batches < max_batches:
            result = consume_batch(client, connection, dataset, batch_size, wait, failpoint)
            if result["input"]:
                metrics.write(json.dumps(result) + "\n")
                metrics.flush()
                batches += 1
    finally:
        client.close()
