import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from imhear_market_data.storage import connect
from imhear_market_data.ticks import Tick

pytestmark = pytest.mark.skipif(
    os.getenv("PIPELINE_INTEGRATION") != "1", reason="Local MySQL required"
)


def make_tick(dataset, seconds=0, price="100", cumulative=1):
    return Tick(
        dataset=dataset,
        symbol="005930",
        event_time=datetime(2026, 12, 3, tzinfo=UTC) + timedelta(seconds=seconds),
        received_at=datetime.now(UTC),
        price=price,
        volume=1,
        cumulative_volume=cumulative,
    )


def test_late_duplicate_and_minute_boundary():
    from imhear_market_data.processing import initialize, latest_quote, process_tick, read_bars

    db = connect()
    initialize(db)
    dataset = "replay-" + uuid.uuid4().hex
    try:
        late = make_tick(dataset, 0, "90", 1)
        newer = make_tick(dataset, 59, "110", 2)
        next_minute = make_tick(dataset, 60, "120", 3)
        assert process_tick(db, newer) == 1
        assert process_tick(db, late) == 1
        assert process_tick(db, next_minute) == 1
        assert process_tick(db, late) == 0
        assert latest_quote(db, dataset, "005930").event_id == next_minute.event_id
        bars = read_bars(
            db, dataset, "005930", late.event_time, next_minute.event_time + timedelta(minutes=1)
        )
        assert len(bars) == 2
        assert (
            bars[0]["open"],
            bars[0]["high"],
            bars[0]["low"],
            bars[0]["close"],
            bars[0]["volume"],
            bars[0]["version"],
        ) == ("90", "110", "90", "110", 2, 2)
        with db.cursor() as c:
            c.execute("SELECT COUNT(*) AS n FROM processing_outbox WHERE dataset=%s", (dataset,))
            assert c.fetchone()["n"] == 3
        db.commit()
    finally:
        db.close()
