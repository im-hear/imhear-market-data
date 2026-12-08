"""Latest-quote events use real transactions; every write is isolated in replay data."""

import hashlib
import json
import os
import uuid
from datetime import timedelta
from pathlib import Path

import pytest
from test_kiwoom_ticks import DAY, NOW, frame

from imhear_market_data import processing
from imhear_market_data.kiwoom_ticks import parse_frame
from imhear_market_data.storage import connect

integration = pytest.mark.skipif(
    os.getenv("PIPELINE_INTEGRATION") != "1", reason="Local MySQL required"
)


@pytest.fixture
def database():
    db = connect()
    processing.initialize(db)
    try:
        yield db
    finally:
        db.close()


@pytest.fixture
def dataset():
    return "replay-kiwoom-" + uuid.uuid4().hex


def trade(dataset, *, received=NOW, **values):
    return parse_frame(frame(**values), dataset, received, DAY)[0]


def events(db, dataset, kind="quote.updated"):
    with db.cursor() as cursor:
        cursor.execute(
            "SELECT payload FROM processing_outbox WHERE dataset=%s ORDER BY id", (dataset,)
        )
        result = [json.loads(row["payload"]) for row in cursor.fetchall()]
    db.commit()
    return [event for event in result if event["type"] == kind]


@integration
def test_latest_event_preserves_source_snapshot(database, dataset):
    tick = trade(dataset)
    assert processing.process_tick(database, tick) == 1
    emitted = events(database, dataset)
    assert len(emitted) == 1
    event = emitted[0]
    assert event["schemaVersion"] == 1
    assert event["dataset"] == dataset
    assert event["symbol"] == "005930"
    assert len(event["eventId"]) == 64
    assert event["eventId"] != tick.event_id
    assert event["data"] == {
        "sourceEventId": tick.event_id,
        "market": "KRX",
        "price": "70000",
        "currency": "KRW",
        "asOf": "2026-12-07T00:00:01+00:00",
        "receivedAt": "2026-12-07T00:00:02+00:00",
        "source": "kiwoom-ticks",
        "orderKey": "202612070000010000000000000000000103",
        "sample": True,
        "coverage": "unknown",
    }
    example = json.loads(
        (Path(__file__).parents[1] / "docs/examples/quote-updated.json").read_text()
    )
    assert example["data"]["sourceEventId"] == trade(example["dataset"]).event_id
    identity = f"{example['dataset']}:005930:quote.updated:{example['data']['sourceEventId']}"
    assert example["eventId"] == hashlib.sha256(identity.encode()).hexdigest()
    assert (
        event["eventId"]
        == hashlib.sha256(f"{dataset}:005930:quote.updated:{tick.event_id}".encode()).hexdigest()
    )
    # Only the replay namespace and its deterministic identities vary per test run.
    example["dataset"] = dataset
    example["eventId"] = event["eventId"]
    example["data"]["sourceEventId"] = tick.event_id
    assert event == example


@integration
def test_duplicate_late_same_second_and_same_price(database, dataset):
    first = trade(dataset)
    newer = trade(dataset, **{"13": "106"})  # Same second and price, new execution.
    late = trade(dataset, **{"20": "090000", "13": "100", "10": "-69000"})
    duplicate = trade(dataset, received=NOW + timedelta(seconds=10))
    for tick in (first, newer, late, duplicate):
        processing.process_tick(database, tick)
    emitted = events(database, dataset)
    assert [e["data"]["sourceEventId"] for e in emitted] == [first.event_id, newer.event_id]
    assert emitted[0]["data"]["orderKey"] < emitted[1]["data"]["orderKey"]
    assert emitted[0]["data"]["receivedAt"] == NOW.isoformat()
    assert len(events(database, dataset, "bar.updated")) == 3
    assert processing.latest_quote(database, dataset, "005930").event_id == newer.event_id


@integration
def test_conflicting_source_does_not_publish_or_change_latest(database, dataset):
    first = trade(dataset)
    processing.process_tick(database, first)
    with pytest.raises(ValueError, match="conflict"):
        processing.process_tick(database, trade(dataset, **{"10": "-71000"}))
    assert [e["data"]["price"] for e in events(database, dataset)] == ["70000"]
    assert processing.latest_quote(database, dataset, "005930").price == first.price


@integration
def test_outbox_failure_rolls_back_projection_and_retry_emits_once(database, dataset, monkeypatch):
    tick = trade(dataset)
    real_enqueue = processing.enqueue

    def fail_after_insert(cursor, dataset, symbol, kind, identity, data):
        real_enqueue(cursor, dataset, symbol, kind, identity, data)
        if kind == "quote.updated":
            raise RuntimeError("outbox transaction interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(processing, "enqueue", fail_after_insert)
        with pytest.raises(RuntimeError, match="interrupted"):
            processing.process_tick(database, tick)
    assert processing.latest_quote(database, dataset, "005930") is None
    assert events(database, dataset) == []
    assert events(database, dataset, "bar.updated") == []
    assert processing.process_tick(database, tick) == 1
    assert processing.process_tick(database, tick) == 0
    assert len(events(database, dataset)) == 1


@integration
def test_kis_output_remains_bar_only(database):
    from test_processing import make_tick

    tick = make_tick("replay-" + uuid.uuid4().hex)
    processing.process_tick(database, tick)
    assert events(database, tick.dataset) == []
    assert len(events(database, tick.dataset, "bar.updated")) == 1


@integration
def test_concurrent_duplicates_keep_quote_event_order_monotonic(database, dataset):
    from concurrent.futures import ThreadPoolExecutor

    ticks = [trade(dataset, **{"13": str(103 + index * 3)}) for index in range(6)]

    def apply(tick):
        db = connect()
        try:
            return processing.process_tick(db, tick)
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=3) as pool:
        assert sum(pool.map(apply, ticks + ticks)) == 6
    emitted = events(database, dataset)
    orders = [event["data"]["orderKey"] for event in emitted]
    assert orders == sorted(set(orders))
    assert emitted[-1]["data"]["sourceEventId"] == ticks[-1].event_id
    assert processing.latest_quote(database, dataset, "005930").event_id == ticks[-1].event_id
    assert len(events(database, dataset, "bar.updated")) == 6


@integration
def test_next_day_lower_price_and_reset_volume_still_advance_quote(database, dataset):
    first = trade(dataset)
    next_day = parse_frame(
        frame(**{"10": "-69000", "13": "3"}),
        dataset,
        NOW + timedelta(days=1),
        DAY + timedelta(days=1),
    )[0]
    processing.process_tick(database, first)
    processing.process_tick(database, next_day)
    emitted = events(database, dataset)
    assert [event["data"]["price"] for event in emitted] == ["70000", "69000"]
    assert emitted[0]["data"]["orderKey"] < emitted[1]["data"]["orderKey"]
    assert emitted[-1]["data"]["asOf"] == "2026-12-08T00:00:01+00:00"


@integration
@pytest.mark.parametrize("price", ["7E+4", "70000.0"])
def test_valid_integral_decimal_wire_price_is_emitted_as_integer_text(database, dataset, price):
    from imhear_market_data.ticks import Tick

    payload = json.loads(trade(dataset).wire())
    payload["price"] = price
    tick = Tick.from_wire(json.dumps(payload).encode())
    processing.process_tick(database, tick)
    assert events(database, dataset)[0]["data"]["price"] == "70000"
