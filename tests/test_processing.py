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


def test_alert_stage_upgrade_late_suppression_and_outbox_retry():
    import json
    from datetime import date

    from imhear_market_data.alerts import Policy, set_reference
    from imhear_market_data.processing import initialize, process_tick, publish_one

    db = connect()
    initialize(db)
    dataset = "replay-" + uuid.uuid4().hex
    policy = Policy()
    try:
        set_reference(db, dataset, "005930", date(2026, 12, 3), date(2026, 12, 2), "100")
        for second, price in [(0, "103"), (1, "104"), (2, "110"), (3, "105")]:
            tick = make_tick(dataset, second, price, second + 1)
            process_tick(db, tick, policy, now=tick.event_time)
        late = make_tick(dataset, 0, "120", 100)
        process_tick(db, late, policy, now=late.event_time + timedelta(seconds=3))
        with db.cursor() as c:
            c.execute(
                "SELECT payload FROM processing_outbox WHERE dataset=%s ORDER BY id", (dataset,)
            )
            alerts = [
                json.loads(r["payload"])
                for r in c.fetchall()
                if json.loads(r["payload"])["type"] == "price.alert"
            ]
        db.commit()
        assert [a["data"]["stage"] for a in alerts] == [3, 10]
        with pytest.raises(RuntimeError):
            publish_one(
                db, dataset, lambda *args: (_ for _ in ()).throw(RuntimeError("unavailable"))
            )
        sent = []
        assert publish_one(db, dataset, lambda k, v: sent.append(json.loads(v))) == 1
        assert len(sent) == 1
    finally:
        db.close()


def test_concurrent_duplicate_and_distinct_events():
    from concurrent.futures import ThreadPoolExecutor

    from imhear_market_data.processing import initialize, process_tick, read_bars

    db = connect()
    initialize(db)
    dataset = "replay-" + uuid.uuid4().hex
    ticks = [make_tick(dataset, i, str(100 + i), i + 1) for i in range(6)]

    def apply(tick):
        connection = connect()
        try:
            return process_tick(connection, tick)
        finally:
            connection.close()

    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            assert sum(pool.map(apply, ticks + ticks)) == 6
        bars = read_bars(
            db, dataset, "005930", ticks[0].event_time, ticks[0].event_time + timedelta(minutes=1)
        )
        assert (bars[0]["volume"], bars[0]["open"], bars[0]["close"]) == (6, "100", "105")
    finally:
        db.close()


def test_rolling_window_cooldown_and_direction():
    import json

    from imhear_market_data.alerts import Policy
    from imhear_market_data.processing import initialize, process_tick

    db = connect()
    initialize(db)
    dataset = "replay-" + uuid.uuid4().hex
    try:
        for index, (second, price) in enumerate(
            [(0, "100"), (300, "102"), (301, "103"), (302, "98")]
        ):
            tick = make_tick(dataset, second, price, index + 1)
            process_tick(db, tick, Policy(), now=tick.event_time)
        with db.cursor() as c:
            c.execute(
                "SELECT payload FROM processing_outbox WHERE dataset=%s ORDER BY id", (dataset,)
            )
            alerts = [
                json.loads(r["payload"])["data"]
                for r in c.fetchall()
                if json.loads(r["payload"])["type"] == "price.alert"
            ]
        db.commit()
        assert [(a["rule"], a["direction"]) for a in alerts] == [
            ("rolling5m", "up"),
            ("rolling5m", "down"),
        ]
    finally:
        db.close()


def test_reference_rejects_wrong_session_and_preserves_existing_price():
    from datetime import date

    from imhear_market_data.alerts import set_reference
    from imhear_market_data.processing import initialize

    db = connect()
    dataset = "replay-" + uuid.uuid4().hex
    day = date(2026, 12, 21)
    prior = date(2026, 12, 18)
    try:
        initialize(db)
        for invalid in [date(2026, 12, 17), date(2026, 12, 20)]:
            with pytest.raises(ValueError, match="preceding"):
                set_reference(db, dataset, "005930", day, invalid, "77000")
        for _ in range(2):
            set_reference(db, dataset, "005930", day, prior, "73000")
        with pytest.raises(ValueError, match="already set"):
            set_reference(db, dataset, "005930", day, prior, "77000")
        with db.cursor() as c:
            c.execute(
                "SELECT reference_date,price FROM processing_reference WHERE dataset=%s",
                (dataset,),
            )
            assert c.fetchall() == [{"reference_date": prior, "price": 73000}]
    finally:
        db.close()
