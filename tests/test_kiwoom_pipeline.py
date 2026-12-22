"""Optional real-infrastructure contract checks, isolated with unique replay datasets."""

import json
import os
import uuid
from datetime import datetime, timedelta

import pytest
from test_kiwoom_ticks import DAY, NOW, frame

from imhear_market_data.kiwoom_ticks import parse_frame

pytestmark = pytest.mark.skipif(
    os.getenv("PIPELINE_INTEGRATION") != "1", reason="Local MySQL/Redis/Kafka required"
)


def test_kiwoom_projection_source_duplicate_and_cache_recovery():
    from imhear_market_data.processing import initialize, process_tick, read_bars
    from imhear_market_data.quote_cache import cache_client, cache_key, recover_quote
    from imhear_market_data.storage import connect, migrate, store_tick

    dataset = "replay-kiwoom-" + uuid.uuid4().hex
    tick = parse_frame(frame(), dataset, NOW, DAY)[0]
    db, cache = connect(), cache_client()
    try:
        migrate(db)
        initialize(db)
        assert store_tick(db, tick) == 1
        assert store_tick(db, tick) == 0
        assert process_tick(db, tick) == 1
        assert process_tick(db, tick) == 0
        bars = read_bars(
            db,
            dataset,
            tick.symbol,
            tick.event_time.replace(second=0),
            tick.event_time.replace(second=0) + timedelta(minutes=1),
        )
        assert bars[0]["source"] == "kiwoom-ticks"
        assert bars[0]["volume"] == 3
        assert recover_quote(db, cache, dataset, tick.symbol).event_id == tick.event_id
        payload = json.loads(cache.hget(cache_key(dataset, tick.symbol), "payload"))
        assert payload["dataset"] == dataset
        cache.delete(cache_key(dataset, tick.symbol))
        assert recover_quote(db, cache, dataset, tick.symbol).event_id == tick.event_id
    finally:
        cache.close()
        db.close()


def test_rest_snapshot_persists_separately_and_repeated_store_is_idempotent():
    from test_kiwoom_snapshot import NOW as snapshot_time
    from test_kiwoom_snapshot import PRICE, ROW, pages

    from imhear_market_data.kiwoom_snapshot import normalize
    from imhear_market_data.rest_snapshot import initialize, store
    from imhear_market_data.storage import connect, migrate

    quote, bars = normalize("paper", "005930", PRICE, pages(ROW), snapshot_time)
    # Synthetic fixture must never overwrite a live quote.
    dataset = "replay-kiwoom-" + uuid.uuid4().hex
    quote["dataset"] = dataset
    db = connect()
    try:
        initialize(db)
        migrate(db)
        store(db, quote, bars)
        store(db, quote, bars)
        with db.cursor() as cursor:
            cursor.execute("SELECT payload FROM market_rest_quotes WHERE dataset=%s", (dataset,))
            stored = json.loads(cursor.fetchone()["payload"])
            assert stored["source"] == "kiwoom-rest-price"
            assert stored["eventTime"] is None
            assert stored["price"] == "70000"
            cursor.execute("SELECT payload FROM market_rest_bars WHERE dataset=%s", (dataset,))
            rows = cursor.fetchall()
            assert len(rows) == 1
            assert json.loads(rows[0]["payload"])["volume"] == 0
            cursor.execute("SELECT COUNT(*) AS n FROM ingestion_ticks WHERE dataset=%s", (dataset,))
            assert cursor.fetchone()["n"] == 0
        db.commit()
    finally:
        db.close()


def test_websocket_quote_delivery_recovers_cache_and_retries_same_event(monkeypatch, tmp_path):
    """Only the provider socket/auth/clock are fake; Kafka, MySQL and Redis are real."""
    import asyncio
    import time

    from confluent_kafka import Consumer
    from test_kiwoom_collector import setup, subscribed
    from test_quote_events import events

    from imhear_market_data import kiwoom_collector as collector
    from imhear_market_data import processing_worker as worker
    from imhear_market_data.broker import Sender, broker_config, consumer, ensure_topics, topic
    from imhear_market_data.processing import initialize, latest_quote, publish_one
    from imhear_market_data.quote_cache import cache_client, cache_key
    from imhear_market_data.storage import connect

    dataset = "replay-kiwoom-" + uuid.uuid4().hex
    # The new subscription replays the last trade, then an older trade.
    first = subscribed(frame(), {"trnm": "SYSTEM", "code": "R10001"})
    older = frame(**{"20": "090000", "13": "100", "10": "+69000"})
    setup(monkeypatch, [first, subscribed(frame(), older)])
    # Synthetic provider frames must never enter a live namespace.
    monkeypatch.setattr(collector, "live_dataset", lambda *args: dataset)
    db, cache = connect(), cache_client()
    client = delivered = None
    try:
        initialize(db)
        ensure_topics(dataset)
        worker.ensure_event_topic(dataset)
        with (tmp_path / "synthetic-capture.jsonl").open("w") as capture:
            asyncio.run(
                collector.collect(
                    "paper", ["005930"], Sender(topic(dataset)), capture, DAY, max_trades=3
                )
            )
        client = consumer(dataset, dataset)

        def cache_failure(*args):
            raise RuntimeError("cache unavailable after DB commit")

        with monkeypatch.context() as patch:
            patch.setattr(worker, "recover_quote", cache_failure)
            deadline = time.monotonic() + 20
            with pytest.raises(RuntimeError, match="cache unavailable"):
                while time.monotonic() < deadline:
                    worker.consume_one(client, db, cache, dataset)
        tick = latest_quote(db, dataset, "005930")
        assert tick.price == 70000
        assert cache.hget(cache_key(dataset, "005930"), "payload") is None
        assert len(events(db, dataset)) == 1

        client.close()
        client = consumer(dataset, dataset)
        deadline = time.monotonic() + 20
        result = {"input": 0}
        while not result["input"] and time.monotonic() < deadline:
            result = worker.consume_one(client, db, cache, dataset)
        assert result == {"input": 1, "processed": 0, "duplicates": 1}
        cached = json.loads(cache.hget(cache_key(dataset, "005930"), "payload"))
        expected = events(db, dataset)[0]
        assert cached["eventId"] == expected["data"]["sourceEventId"]
        assert cached["price"] == expected["data"]["price"] == "70000"
        assert datetime.fromisoformat(cached["eventTime"]) == datetime.fromisoformat(
            expected["data"]["asOf"]
        )
        assert datetime.fromisoformat(cached["receivedAt"]) == datetime.fromisoformat(
            expected["data"]["receivedAt"]
        )

        # Reconnected duplicate is idempotent. Late input updates the bar only.
        for duplicate in (1, 0):
            result = {"input": 0}
            deadline = time.monotonic() + 20
            while not result["input"] and time.monotonic() < deadline:
                result = worker.consume_one(client, db, cache, dataset)
            assert result["input"] == 1 and result["duplicates"] == duplicate
        assert latest_quote(db, dataset, "005930").event_id == tick.event_id
        assert json.loads(cache.hget(cache_key(dataset, "005930"), "payload")) == cached
        assert events(db, dataset) == [expected]
        assert events(db, dataset, "bar.updated")[-1]["data"]["volume"] == 6

        sender = Sender(worker.event_topic(dataset))

        def ack_then_fail(key, value):
            assert json.loads(value)["type"] == "quote.updated"
            sender.send(key, value)
            raise RuntimeError("ack before sent marker commit")

        with pytest.raises(RuntimeError, match="ack before"):
            publish_one(db, dataset, ack_then_fail)
        assert publish_one(db, dataset, sender.send) == 1
        assert publish_one(db, dataset, sender.send) == 1  # Existing bar.updated still delivered.
        assert publish_one(db, dataset, sender.send) == 1  # Late bar correction.
        assert publish_one(db, dataset, sender.send) == 0
        delivered = Consumer(
            {
                **broker_config(),
                "group.id": dataset + "-be",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        delivered.subscribe([worker.event_topic(dataset)])
        messages = []
        deadline = time.monotonic() + 20
        while len(messages) < 4 and time.monotonic() < deadline:
            message = delivered.poll(1)
            if message is not None:
                assert message.error() is None
                assert message.key() == b"005930"
                messages.append(json.loads(message.value()))
        assert [m["type"] for m in messages] == [
            "quote.updated",
            "quote.updated",
            "bar.updated",
            "bar.updated",
        ]
        assert messages[0] == messages[1] == expected
    finally:
        if client is not None:
            client.close()
        if delivered is not None:
            delivered.close()
        cache.close()
        db.close()
