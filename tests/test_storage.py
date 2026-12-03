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
