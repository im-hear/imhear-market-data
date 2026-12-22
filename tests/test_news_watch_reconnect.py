from argparse import Namespace
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from imhear_market_data.core import document_worker
from imhear_market_data.core.document_worker import RunContext
from imhear_market_data.news import watch
from imhear_market_data.news.client import NewsError


def test_healthy_idle_reconnection_resets_retry_window_and_closes_every_connection(monkeypatch):
    now = datetime(2026, 12, 10, tzinfo=UTC)
    elapsed = [0]
    connections = []
    monkeypatch.setattr(document_worker.time, "perf_counter", lambda: elapsed[0])
    monkeypatch.setenv("NAVER_NEWS_CLIENT_ID", "synthetic-key")
    monkeypatch.setenv("NAVER_NEWS_CLIENT_SECRET", "synthetic-secret")

    class DB:
        closed = False

        def close(self):
            self.closed = True

    def connect():
        if not connections:
            connections.append(DB())
            raise psycopg.OperationalError("first-outage")
        db = DB()
        connections.append(db)
        return db

    heartbeats = [0]

    class State:
        def __init__(self, db, targets, **kwargs):
            self.db = db

        def acquire(self):
            return True

        def register(self, *args, **kwargs):
            pass

        def next_due(self):
            return now + timedelta(seconds=600)

        def heartbeat(self):
            heartbeats[0] += 1
            if heartbeats[0] == 1:
                elapsed[0] = 100
                return
            elapsed[0] = 200
            if len(connections) == 2:
                raise psycopg.OperationalError("second-independent-outage")
            raise KeyboardInterrupt

        def release(self):
            raise psycopg.OperationalError("cleanup-failed")

    monkeypatch.setattr(watch, "ScheduleStore", State)
    monkeypatch.setattr(watch, "NewsStore", lambda db: None)
    monkeypatch.setattr(
        watch,
        "collect_due",
        lambda *a, **k: dict(attempted=0, failed=0, capped=0, gaps=0, paused_until=None),
    )
    run = RunContext("news", "watch", NewsError)
    args = Namespace(
        interval=600,
        lookback_hours=2,
        max_pages=10,
        daily_budget=20000,
        max_retries=3,
        reset_errors=False,
        once=False,
    )
    with pytest.raises(KeyboardInterrupt):
        watch.run_watch(
            args, [], run, connect_factory=connect, sleep=lambda _: None, clock=lambda: now
        )
    assert len(connections) == 3
    assert all(db.closed for db in connections[1:])


def test_lost_session_after_budget_reservation_blocks_http(monkeypatch):
    import httpx

    from imhear_market_data.news.client import NewsClient

    calls = []

    def disconnected():
        raise psycopg.OperationalError("lost-session")

    source = NewsClient(
        "synthetic-key",
        "synthetic-secret",
        client=httpx.Client(transport=httpx.MockTransport(lambda request: calls.append(1))),
        reserve=lambda: None,
        sleep=lambda _: None,
        before_request=disconnected,
    )
    try:
        with pytest.raises(psycopg.OperationalError):
            source.page("query", 1)
        assert not calls
    finally:
        source.close()
