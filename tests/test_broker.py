from datetime import UTC, datetime

import pytest


def test_db_failure_leaves_offset_uncommitted(monkeypatch):
    from imhear_market_data import broker
    from imhear_market_data.ticks import Tick

    tick = Tick(
        dataset="replay-offset",
        symbol="005930",
        event_time=datetime.now(UTC),
        received_at=datetime.now(UTC),
        price="100",
        volume=1,
        cumulative_volume=1,
    )

    class Message:
        def error(self):
            return None

        def value(self):
            return tick.wire()

        def key(self):
            return b"005930"

        def timestamp(self):
            return (1, 1)

    class Client:
        committed = False

        def poll(self, timeout):
            return Message()

        def commit(self, **kwargs):
            self.committed = True

    client = Client()

    def unavailable(*args):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(broker, "store_tick", unavailable)
    with pytest.raises(RuntimeError):
        broker.consume_one(client, None, tick.dataset)
    assert not client.committed
    monkeypatch.setattr(broker, "store_tick", lambda *args: 1)
    assert broker.consume_one(client, None, tick.dataset)["inserted"] == 1
    assert client.committed


def test_storage_latency_excludes_offset_commit_wait(monkeypatch):
    from imhear_market_data import broker
    from imhear_market_data.ticks import Tick

    clock = [1000.0]
    monkeypatch.setattr(broker.time, "time", lambda: clock[0])
    monkeypatch.setattr(broker.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(broker, "store_tick", lambda *args: 1)
    tick = Tick(
        dataset="replay-metrics",
        symbol="005930",
        event_time=datetime.fromtimestamp(999, UTC),
        received_at=datetime.fromtimestamp(999, UTC),
        price="100",
        volume=1,
        cumulative_volume=1,
    )

    class Message:
        def error(self):
            return None

        def value(self):
            return tick.wire()

        def key(self):
            return b"005930"

    class Client:
        def poll(self, timeout):
            return Message()

        def commit(self, **kwargs):
            clock[0] += 2

    result = broker.consume_one(Client(), None, tick.dataset)
    assert result["receivedToStoredMs"] == 1000
    assert result["offsetCommitMs"] == 2000
