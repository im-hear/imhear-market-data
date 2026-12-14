import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from imhear_market_data.documents.postgres import connect
from imhear_market_data.news.postgres import migrate
from imhear_market_data.news.schedule_store import ScheduleStore

pytestmark = pytest.mark.skipif(
    os.getenv("DOCUMENTS_PG_INTEGRATION") != "1", reason="Isolated PG required"
)
NOW = datetime(2026, 12, 10, 8, tzinfo=UTC)


@pytest.fixture
def state():
    assert os.environ.get("DOCUMENT_PG_DATABASE", "").endswith("_test")
    db = connect()
    migrate(db)
    query = "schedule-" + uuid.uuid4().hex
    rows = [{"symbol": "005930", "query": query}, {"symbol": "000660", "query": query}]
    state = ScheduleStore(db, rows)
    try:
        yield state, rows
    finally:
        state.release()
        with db.transaction():
            db.execute(
                "DELETE FROM naver_news_collection_state WHERE job_key=ANY(%s)", (state.keys,)
            )
        db.close()


def test_registration_order_persistence_and_reset_are_target_scoped(state):
    store, rows = state
    assert store.acquire()
    store.register(NOW)
    due = store.due(NOW)
    assert [r["symbol"] for r in due] == ["005930", "000660"]
    item = due[0]
    store.started(item, NOW)
    store.succeeded(
        item,
        NOW + timedelta(seconds=5),
        NOW + timedelta(seconds=600),
        {"coverage": "window", "observed": 4, "changed": 1, "events": 1},
    )
    other = connect()
    try:
        again = ScheduleStore(other, rows)
        assert not again.acquire()
        again.register(NOW + timedelta(seconds=10))
        assert [r["symbol"] for r in again.due(NOW + timedelta(seconds=10))] == ["000660"]
    finally:
        other.close()
    store.failed(due[1], NOW, "invalid-response", None)
    assert not store.due(NOW + timedelta(seconds=30))
    store.register(NOW + timedelta(seconds=30), reset_errors=True)
    assert [r["symbol"] for r in store.due(NOW + timedelta(seconds=30))] == ["000660"]


def test_lock_transfer_and_failure_count_survives_restart(state):
    store, rows = state
    assert store.acquire()
    store.register(NOW)
    item = store.due(NOW)[0]
    store.failed(item, NOW, "unstable-order", NOW + timedelta(seconds=60))
    other = connect()
    try:
        assert not ScheduleStore(other, rows).acquire()
        store.release()
        restarted = ScheduleStore(other, rows)
        assert restarted.acquire()
        assert {r["symbol"]: r["failures"] for r in restarted.due(NOW + timedelta(seconds=61))}[
            "005930"
        ] == 1
        restarted.release()
    finally:
        other.close()


def test_closed_worker_connection_releases_its_leader_lock(state):
    store, rows = state
    other = connect()
    leader = ScheduleStore(other, rows)
    assert leader.acquire()
    other.close()
    assert store.acquire()


def test_inflight_claim_delays_takeover_but_expires(state):
    store, targets = state
    assert store.acquire()
    store.register(NOW)
    item = store.due(NOW)[0]
    store.started(item, NOW)
    store.release()
    other = connect()
    try:
        successor = ScheduleStore(other, targets)
        assert successor.acquire()
        assert "005930" not in [r["symbol"] for r in successor.due(NOW + timedelta(seconds=1))]
        assert "005930" in [r["symbol"] for r in successor.due(NOW + timedelta(seconds=1801))]
    finally:
        other.close()
