"""Opt-in end-to-end smoke test against an isolated DB, Kafka broker and local Ollama."""

import json
import os
from contextlib import closing
from statistics import median
from time import perf_counter
from uuid import uuid4

import pytest
from confluent_kafka import Consumer
from test_rag import rag_db as rag_db
from test_rag import sample

from imhear_market_data.broker import Sender, broker_config
from imhear_market_data.documents.postgres import publish_outbox
from imhear_market_data.rag.embedding import VERSION, Embedder
from imhear_market_data.rag.index import index_one, migrate
from imhear_market_data.rag.store import TOPIC, article
from imhear_market_data.rag.worker import ensure_topic, handle


@pytest.mark.skipif(os.getenv("RAG_LIVE") != "1", reason="Dedicated test broker required")
def test_local_stack(rag_db):
    db = rag_db
    migrate(db)
    ensure_topic()
    item = sample(slug="smoke-" + uuid4().hex)
    identity = "wikinews:" + item.slug
    assert article(db, item)
    with (
        closing(
            Consumer(
                {
                    **broker_config(),
                    "group.id": "test-" + uuid4().hex,
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                    "auto.offset.reset": "earliest",
                }
            )
        ) as consumer,
        closing(Embedder()) as encoder,
    ):
        consumer.subscribe([TOPIC])
        assert publish_outbox(db, Sender(TOPIC), "rag_outbox", "rag:publish") == 1
        deadline = perf_counter() + 30
        while perf_counter() < deadline:
            msg = consumer.poll(1)
            if msg is not None and msg.key() == identity.encode():
                break
        else:
            pytest.fail("Missing test message")
        assert handle(db, encoder, consumer, msg) == 1
        assert handle(db, encoder, consumer, msg) == 0
        times = []
        for _ in range(10):
            start = perf_counter()
            assert index_one(db, encoder, identity, force=True) == 1
            times.append((perf_counter() - start) * 1000)
        query = encoder.embed(["삼성전자의 태블릿 공개"])[0]
        row = db.execute(
            """SELECT document_id,embedding <=> %s::vector AS distance
            FROM rag_search WHERE model_version=%s ORDER BY distance LIMIT 1""",
            (json.dumps(query), VERSION),
        ).fetchone()
        assert row["document_id"] == identity and 0 <= row["distance"] <= 2
        print(
            "p50/max ms",
            round(median(times), 2),
            round(max(times), 2),
            "distance",
            round(row["distance"], 4),
        )
