import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from imhear_market_data.storage import connect, migrate, publish_outbox, store_batch
from imhear_market_data.ticks import Tick

pytestmark = pytest.mark.skipif(
    os.getenv("PIPELINE_INTEGRATION") != "1", reason="Requires local MySQL integration environment"
)


@pytest.fixture
def db():
    connection = connect()
    migrate(connection)
    yield connection
    connection.close()


@pytest.fixture
def trade():
    return Tick(
        dataset="replay-" + uuid.uuid4().hex,
        symbol="005930",
        event_time=datetime(2026, 12, 3, tzinfo=UTC),
        received_at=datetime.now(UTC),
        price="100",
        volume=2,
        cumulative_volume=2,
    )


def test_late_duplicate_and_conflict(db, trade):
    later = trade.model_copy(
        update={
            "event_time": trade.event_time + timedelta(seconds=2),
            "price": trade.price + 10,
            "cumulative_volume": 4,
        }
    )
    assert store_batch(db, [later]) == 1
    assert store_batch(db, [trade, trade, later]) == 1
    with db.cursor() as cursor:
        cursor.execute("SELECT * FROM bars WHERE dataset=%s", (trade.dataset,))
        bar = cursor.fetchone()
    assert (bar["open_price"], bar["close_price"], bar["volume"], bar["version"]) == (
        100,
        110,
        4,
        2,
    )
    with pytest.raises(ValueError, match="conflict"):
        store_batch(db, [trade.model_copy(update={"price": trade.price + 1})])
    assert store_batch(db, [trade]) == 0


def test_failed_outbox_send_is_retryable(db, trade):
    store_batch(db, [trade])

    def fail(*args):
        raise RuntimeError("Kafka unavailable")

    with pytest.raises(RuntimeError):
        publish_outbox(db, fail, trade.dataset)
    sent = []
    assert publish_outbox(db, lambda *args: sent.append(args), trade.dataset) == 1
    assert publish_outbox(db, lambda *args: sent.append(args), trade.dataset) == 0
    assert len(sent) == 1


def test_overlapping_multibar_transaction_reads_latest_committed_tick(db, trade, monkeypatch):
    from pymysql.cursors import DictCursor

    later = trade.model_copy(
        update={"event_time": trade.event_time + timedelta(minutes=1), "cumulative_volume": 4}
    )
    second = connect()
    injected = False

    class InterleavedCursor(DictCursor):
        def execute(self, query, args=None):
            nonlocal injected
            result = super().execute(query, args)
            if (
                isinstance(query, str)
                and query.startswith("SELECT event_id,fingerprint FROM ticks")
                and not injected
            ):
                injected = True
                store_batch(second, [later])
            return result

    monkeypatch.setattr(db, "cursor", lambda: InterleavedCursor(db))
    try:
        assert store_batch(db, [trade, later]) == 1
        with db.cursor() as cursor:
            cursor.execute("SELECT SUM(volume) AS n FROM bars WHERE dataset=%s", (trade.dataset,))
            assert cursor.fetchone()["n"] == 4
    finally:
        second.close()
