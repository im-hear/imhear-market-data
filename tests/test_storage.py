import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("PIPELINE_INTEGRATION") != "1", reason="Local MySQL required"
)


def test_raw_duplicate_conflict_and_out_of_order():
    from imhear_market_data.storage import connect, migrate, store_tick
    from imhear_market_data.ticks import Tick

    db = connect()
    try:
        migrate(db)
        tick = Tick(
            dataset="replay-" + uuid.uuid4().hex,
            symbol="005930",
            event_time=datetime(2026, 12, 3, tzinfo=UTC),
            received_at=datetime.now(UTC),
            price="100",
            volume=2,
            cumulative_volume=2,
        )
        later = tick.model_copy(
            update={"event_time": tick.event_time + timedelta(seconds=1), "cumulative_volume": 4}
        )
        assert store_tick(db, later) == 1
        assert store_tick(db, tick) == 1
        assert store_tick(db, tick.model_copy(update={"received_at": datetime.now(UTC)})) == 0
        with pytest.raises(ValueError, match="conflict"):
            store_tick(db, tick.model_copy(update={"price": tick.price + 1}))
        with db.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) AS n, SUM(volume) AS v FROM ingestion_ticks WHERE dataset=%s",
                (tick.dataset,),
            )
            assert cur.fetchone() == {"n": 2, "v": 4}
        db.commit()
    finally:
        db.close()


def test_kafka_restart_after_database_commit_keeps_one_row():
    import time

    from imhear_market_data.broker import Sender, consume_one, consumer, ensure_topics, topic
    from imhear_market_data.storage import connect, migrate, store_tick
    from imhear_market_data.ticks import Tick

    dataset = "replay-" + uuid.uuid4().hex
    tick = Tick(
        dataset=dataset,
        symbol="005930",
        event_time=datetime.now(UTC),
        received_at=datetime.now(UTC),
        price="100",
        volume=1,
        cumulative_volume=1,
    )
    ensure_topics(dataset)
    Sender(topic(dataset)).send(tick.symbol, tick.wire())
    db = connect()
    first = consumer(dataset, dataset)
    try:
        migrate(db)
        deadline = time.monotonic() + 20
        message = None
        while message is None and time.monotonic() < deadline:
            message = first.poll(1)
        assert message is not None and not message.error()
        assert store_tick(db, Tick.from_wire(message.value())) == 1
        # No offset commit: the restarted consumer must receive the stored event again.
    finally:
        first.close()
    second = consumer(dataset, dataset)
    try:
        deadline = time.monotonic() + 20
        result = {"input": 0}
        while not result["input"] and time.monotonic() < deadline:
            result = consume_one(second, db, dataset)
        assert result["duplicates"] == 1
        with db.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS n FROM ingestion_ticks WHERE dataset=%s", (dataset,))
            assert cur.fetchone()["n"] == 1
        db.commit()
        position = second.committed(second.assignment(), timeout=10)
        assert sum(p.offset for p in position if p.offset >= 0) == 1
    finally:
        second.close()
        db.close()
