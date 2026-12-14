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


def test_policy_replans_only_completed_targets_preserving_retry_and_inflight_claim(state):
    from imhear_market_data.news.polling import read_policy

    store, targets = state
    assert store.acquire()
    store.register(NOW)
    first, second = store.due(NOW)
    store.started(first, NOW)
    store.succeeded(
        first,
        NOW,
        NOW + timedelta(minutes=10),
        {"coverage": "window", "observed": 0, "changed": 0, "events": 0},
    )
    store.failed(second, NOW, "transport", NOW + timedelta(minutes=1))
    store.replan(read_policy(), NOW + timedelta(seconds=10))
    rows = store.due(NOW + timedelta(minutes=15))
    by_symbol = {row["symbol"]: row for row in rows}
    assert by_symbol["005930"]["next_run_at"] == NOW + timedelta(minutes=15)
    assert by_symbol["000660"]["next_run_at"] == NOW + timedelta(minutes=1)
    store.started(by_symbol["005930"], NOW + timedelta(minutes=15))
    store.replan(read_policy(), NOW + timedelta(minutes=15, seconds=1))
    with store.db.transaction():
        claimed = store.db.execute(
            "SELECT next_run_at FROM naver_news_collection_state WHERE job_key=%s",
            (first["job_key"],),
        ).fetchone()
    assert claimed["next_run_at"] == NOW + timedelta(minutes=45)


def test_policy_catches_up_once_when_shorter_morning_band_starts(state):
    from imhear_market_data.news.polling import read_policy

    store, _ = state
    before = NOW.replace(hour=22) - timedelta(days=1)  # KST07:00
    store.register(before)
    row = store.due(before)[0]
    store.started(row, before)
    store.succeeded(
        row,
        before,
        before + timedelta(hours=2),
        {"coverage": "window", "observed": 0, "changed": 0, "events": 0},
    )
    after = before + timedelta(hours=1, minutes=5)
    store.replan(read_policy(), after)
    with store.db.transaction():
        due = store.db.execute(
            "SELECT next_run_at FROM naver_news_collection_state WHERE job_key=%s",
            (row["job_key"],),
        ).fetchone()["next_run_at"]
    assert due == after


def test_restart_uses_finish_time_after_a_slow_scan_crosses_a_band_boundary(state):
    from imhear_market_data.news.polling import read_policy

    store, _ = state
    started = NOW.replace(hour=6, minute=59)
    finished = started + timedelta(minutes=2)
    scheduled = finished.replace(minute=15)
    store.register(started)
    row = store.due(started)[0]
    store.started(row, started)
    store.succeeded(
        row,
        finished,
        scheduled,
        {"coverage": "window", "observed": 0, "changed": 0, "events": 0},
        window_end=started,
    )
    store.replan(read_policy(), finished + timedelta(minutes=1))
    with store.db.transaction():
        actual = store.db.execute(
            "SELECT next_run_at FROM naver_news_collection_state WHERE job_key=%s",
            (row["job_key"],),
        ).fetchone()["next_run_at"]
    assert actual == scheduled


def test_changed_policy_replans_completed_capped_scan_but_preserves_its_new_claim(state):
    from dataclasses import replace

    from imhear_market_data.news.polling import read_policy

    store, _ = state
    started = NOW.replace(day=25, hour=0)  # KST09:00 holiday
    store.register(started)
    row = store.due(started)[0]
    store.started(row, started)
    store.succeeded(
        row,
        started + timedelta(seconds=1),
        started + timedelta(hours=1),
        {"coverage": "capped", "observed": 100, "changed": 0, "events": 0},
        window_end=started,
    )
    policy = replace(read_policy(), extra_open=frozenset([started.date()]))
    store.replan(policy, started + timedelta(minutes=5))
    with store.db.transaction():
        actual = store.db.execute(
            "SELECT * FROM naver_news_collection_state WHERE job_key=%s", (row["job_key"],)
        ).fetchone()
    assert actual["next_run_at"] == started + timedelta(minutes=10)
    assert actual["last_succeeded_at"] is None and actual["last_window_end"] is None
    store.started(actual, started + timedelta(minutes=10))
    store.replan(policy, started + timedelta(minutes=11))
    with store.db.transaction():
        actual = store.db.execute(
            "SELECT next_run_at FROM naver_news_collection_state WHERE job_key=%s",
            (row["job_key"],),
        ).fetchone()["next_run_at"]
    assert actual == started + timedelta(minutes=40)


def test_completed_legacy_record_without_window_end_adopts_policy(state):
    from imhear_market_data.news.polling import read_policy

    store, _ = state
    store.register(NOW)
    row = store.due(NOW)[0]
    store.started(row, NOW)
    store.succeeded(
        row,
        NOW,
        NOW + timedelta(minutes=10),
        {"coverage": "window", "observed": 0, "changed": 0, "events": 0},
    )
    with store.db.transaction():
        store.db.execute(
            "UPDATE naver_news_collection_state SET last_window_end=NULL,"
            "last_completed_at=NULL WHERE job_key=%s",
            (row["job_key"],),
        )
    store.replan(read_policy(), NOW + timedelta(seconds=10))
    with store.db.transaction():
        actual = store.db.execute(
            "SELECT next_run_at FROM naver_news_collection_state WHERE job_key=%s",
            (row["job_key"],),
        ).fetchone()["next_run_at"]
    assert actual == NOW + timedelta(minutes=15)
