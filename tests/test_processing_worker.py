import pytest
from test_processing import make_tick


def test_cache_failure_does_not_commit_offset(monkeypatch):
    from imhear_market_data import processing_worker as worker

    tick = make_tick("replay-worker")

    class Message:
        def error(self):
            return None

        def key(self):
            return b"005930"

        def value(self):
            return tick.wire()

    class Client:
        committed = False

        def poll(self, timeout):
            return Message()

        def commit(self, **kwargs):
            self.committed = True

    c = Client()
    monkeypatch.setattr(worker, "process_tick", lambda *args, **kwargs: 1)

    def failed(*args):
        raise RuntimeError("cache unavailable")

    monkeypatch.setattr(worker, "recover_quote", failed)
    with pytest.raises(RuntimeError):
        worker.consume_one(c, None, None, tick.dataset)
    assert not c.committed
    monkeypatch.setattr(worker, "recover_quote", lambda *args: tick)
    assert worker.consume_one(c, None, None, tick.dataset)["processed"] == 1
    assert c.committed


@pytest.mark.skipif(
    __import__("os").getenv("PIPELINE_INTEGRATION") != "1", reason="Local services required"
)
def test_real_consumer_restarts_after_cache_failure(monkeypatch):
    import time
    import uuid
    from datetime import timedelta

    from imhear_market_data import processing_worker as worker
    from imhear_market_data.broker import Sender, consumer, ensure_topics, topic
    from imhear_market_data.processing import initialize, publish_one, read_bars
    from imhear_market_data.quote_cache import cache_client, cache_key
    from imhear_market_data.storage import connect

    dataset = "replay-" + uuid.uuid4().hex
    tick = make_tick(dataset)
    db, cache = connect(), cache_client()
    initialize(db)
    ensure_topics(dataset)
    worker.ensure_event_topic(dataset)
    Sender(topic(dataset)).send(tick.symbol, tick.wire())
    client = consumer(dataset, dataset)
    real_recover = worker.recover_quote

    def unavailable(*args):
        raise RuntimeError("cache unavailable after DB commit")

    monkeypatch.setattr(worker, "recover_quote", unavailable)
    try:
        deadline = time.monotonic() + 20
        with pytest.raises(RuntimeError):
            while time.monotonic() < deadline:
                worker.consume_one(client, db, cache, dataset)
        client.close()
        client = consumer(dataset, dataset)
        monkeypatch.setattr(worker, "recover_quote", real_recover)
        deadline = time.monotonic() + 20
        result = {"input": 0}
        while not result["input"] and time.monotonic() < deadline:
            result = worker.consume_one(client, db, cache, dataset)
        assert result == {"input": 1, "processed": 0, "duplicates": 1}
        bars = read_bars(
            db, dataset, tick.symbol, tick.event_time, tick.event_time + timedelta(minutes=1)
        )
        assert bars[0]["volume"] == bars[0]["version"] == 1
        assert cache.hget(cache_key(dataset, tick.symbol), "eventId") == tick.event_id
        sent = []
        sender = Sender(worker.event_topic(dataset))

        def send_then_fail(key, value):
            sender.send(key, value)
            sent.append(value)
            raise RuntimeError("ack received; sent marker not committed")

        with pytest.raises(RuntimeError):
            publish_one(db, dataset, send_then_fail)

        def retry(key, value):
            sender.send(key, value)
            sent.append(value)

        assert publish_one(db, dataset, retry) == 1
        assert sent[0] == sent[1]
    finally:
        client.close()
        cache.close()
        db.close()
