"""Optional real-infrastructure contract checks, isolated with unique replay datasets."""

import json
import os
import uuid
from datetime import timedelta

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
