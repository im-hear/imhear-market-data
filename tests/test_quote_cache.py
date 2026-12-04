import os
import uuid
from datetime import timedelta

import pytest
from test_processing import make_tick


def test_quote_freshness_is_source_time_and_replay_is_not_tradeable():
    from imhear_market_data.quote_cache import quote_view

    tick = make_tick("live-paper")
    assert quote_view(tick, tick.event_time, 30)["status"] == "fresh"
    assert quote_view(tick, tick.event_time + timedelta(seconds=31), 30)["status"] == "stale"
    assert quote_view(tick, tick.event_time - timedelta(seconds=1), 30)["status"] == "future"
    assert quote_view(make_tick("replay-example"), tick.event_time, 30)["status"] == "sample"


@pytest.mark.skipif(os.getenv("PIPELINE_INTEGRATION") != "1", reason="Local Redis/MySQL required")
def test_cache_order_and_recovery_uses_latest_database():
    from imhear_market_data.processing import initialize, process_tick
    from imhear_market_data.quote_cache import cache_client, cache_key, put_quote, recover_quote
    from imhear_market_data.storage import connect

    client = cache_client()
    db = connect()
    initialize(db)
    dataset = "replay-" + uuid.uuid4().hex
    old = make_tick(dataset)
    new = make_tick(dataset, 60, "120", 2)
    try:
        process_tick(db, old)
        process_tick(db, new)
        assert put_quote(client, new) == 1
        assert put_quote(client, old) == 0
        client.delete(cache_key(dataset, "005930"))
        # Reprocessing an old tick after Redis loss must restore current DB state.
        process_tick(db, old)
        assert recover_quote(db, client, dataset, "005930").event_id == new.event_id
        assert client.hget(cache_key(dataset, "005930"), "eventId") == new.event_id
    finally:
        client.close()
        db.close()
