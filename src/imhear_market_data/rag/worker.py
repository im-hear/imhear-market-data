"""Run separately from source collection and alerts. Stop on failure for safe replay."""

import argparse
from contextlib import closing

from confluent_kafka import Consumer, KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from pydantic import BaseModel, ConfigDict, Field

from imhear_market_data.broker import broker_config
from imhear_market_data.documents.postgres import connect

from .embedding import Embedder
from .index import backfill, index_one, migrate
from .store import TOPIC


class Event(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)
    schemaVersion: int = Field(ge=1, le=1)
    documentId: str = Field(
        pattern=r"^(dart:[0-9]{14}|policy:[0-9]{9}:[0-9]{6}|wikinews:[a-z0-9-]{1,100})$"
    )
    version: int = Field(gt=0)
    chunkVersion: int = Field(gt=0)


def handle(db, embedder, consumer, msg):
    if msg.error():
        raise KafkaException(msg.error())
    event = Event.model_validate_json(msg.value())
    if msg.topic() != TOPIC or msg.key() != event.documentId.encode():
        raise ValueError("Unexpected event key")
    # Events are invalidation signals. Never use event content as model input.
    count = index_one(db, embedder, event.documentId, budget=480)
    partitions = consumer.commit(message=msg, asynchronous=False)
    if not partitions or any(p.error for p in partitions):
        raise RuntimeError("Kafka commit failed")
    return count


def consume(db, embedder):
    with closing(
        Consumer(
            {
                **broker_config(),
                "group.id": "imhear.rag.embed.v1",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
                "max.poll.interval.ms": 900000,
            }
        )
    ) as consumer:
        consumer.subscribe([TOPIC])
        while True:
            msg = consumer.poll(1)
            if msg is not None:
                print("indexed chunks", handle(db, embedder, consumer, msg), flush=True)


def ensure_topic():
    admin = AdminClient(broker_config())
    future = admin.create_topics(
        [NewTopic(TOPIC, num_partitions=3, replication_factor=1)], request_timeout=20
    )[TOPIC]
    try:
        future.result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("job", choices=["init", "topic", "backfill", "reindex", "consume"])
    args = parser.parse_args()
    if args.job == "topic":
        ensure_topic()
        return
    with connect() as db:
        if args.job == "init":
            migrate(db)
            return
        with closing(Embedder()) as embedder:
            if args.job == "consume":
                consume(db, embedder)
            else:
                print("indexed chunks", backfill(db, embedder, force=args.job == "reindex"))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit(f"RAG indexing failed ({type(exc).__name__})") from None
