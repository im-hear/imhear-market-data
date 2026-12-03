"""Projection consumer: MySQL transaction, recoverable Redis write, then offset."""

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from imhear_market_data.broker import broker_config, topic
from imhear_market_data.processing import process_tick
from imhear_market_data.quote_cache import recover_quote
from imhear_market_data.ticks import Tick


def event_topic(dataset):
    topic(dataset)
    return f"imhear.{dataset}.derived.v1"


def ensure_event_topic(dataset):
    # Keep the native client alive until its asynchronous topic requests finish.
    admin = AdminClient(broker_config())
    for future in admin.create_topics(
        [NewTopic(event_topic(dataset), num_partitions=3, replication_factor=1)],
        request_timeout=20,
    ).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def consume_one(client, db, cache, dataset, policy=None):
    message = client.poll(1)
    if message is None:
        return {"input": 0}
    if message.error():
        raise KafkaException(message.error())
    tick = Tick.from_wire(message.value())
    if tick.dataset != dataset or message.key() != tick.symbol.encode():
        raise ValueError("Invalid routing")
    processed = process_tick(db, tick, policy)
    # Redis loss + old replay must read authoritative latest, never cache the old input.
    recover_quote(db, cache, dataset, tick.symbol)
    client.commit(message=message, asynchronous=False)
    return {"input": 1, "processed": processed, "duplicates": 1 - processed}
