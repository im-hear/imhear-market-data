import json
import os
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest
from test_news_postgres import db  # noqa: F401

from imhear_market_data.news.client import NewsClient, NewsError
from imhear_market_data.news.postgres import NewsStore
from imhear_market_data.news.schedule_store import ScheduleStore
from imhear_market_data.news.scheduler import WatchSettings
from imhear_market_data.news.watch import collect_due

pytestmark = pytest.mark.skipif(
    os.getenv("DOCUMENTS_PG_INTEGRATION") != "1", reason="Isolated PG required"
)

NOW = datetime(2026, 12, 10, 8, tzinfo=UTC)


@pytest.fixture
def context(db):  # noqa: F811 - fixture imported from the PostgreSQL regression module.
    suffix = uuid.uuid4().hex
    targets = [
        {"symbol": "005930", "query": "first-" + suffix},
        {"symbol": "000660", "query": "second-" + suffix},
    ]
    state = ScheduleStore(db, targets)
    assert state.acquire()
    state.register(NOW)
    store = NewsStore(db)
    logs = []
    try:
        yield state, store, lambda status, **fields: logs.append({"status": status, **fields}), logs
    finally:
        state.release()
        with db.transaction():
            db.execute(
                "DELETE FROM naver_news_collection_state WHERE job_key=ANY(%s)", (state.keys,)
            )


def response(title="Title", description="snippet"):
    return {
        "total": 1,
        "start": 1,
        "display": 1,
        "items": [
            {
                "title": title,
                "description": description,
                "originallink": "https://example.test/watch",
                "link": "https://example.test/watch",
                "pubDate": "Thu, 10 Dec 2026 08:00:00 +0000",
            }
        ],
    }


def client(handler, reserve=None):
    return NewsClient(
        "synthetic-key",
        "synthetic-secret",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep=lambda _: None,
        reserve=reserve,
    )


def test_polling_new_duplicate_and_revision_preserve_source_and_outbox(context):
    state, store, emit, logs = context
    version = ["Initial"]
    calls = []

    def handle(request):
        calls.append(1)
        return httpx.Response(200, json=response(version[0], request.url.params["query"]))

    with_client = client(handle)
    try:
        first = collect_due(
            state, store, with_client, WatchSettings(), clock=lambda: NOW, emit=emit
        )
        assert first["attempted"] == 2 and first["changed"] == 1 and first["events"] == 2
        assert (
            collect_due(
                state,
                store,
                with_client,
                WatchSettings(),
                clock=lambda: NOW + timedelta(seconds=599),
                emit=emit,
            )["attempted"]
            == 0
        )
        version[0] = "Revised"
        revised = collect_due(
            state,
            store,
            with_client,
            WatchSettings(),
            clock=lambda: NOW + timedelta(seconds=600),
            emit=emit,
        )
        assert revised["changed"] == 1 and revised["events"] == 2
        duplicate = collect_due(
            state,
            store,
            with_client,
            WatchSettings(),
            clock=lambda: NOW + timedelta(seconds=1200),
            emit=emit,
        )
        assert duplicate["changed"] == 0 and duplicate["events"] == 0
        with store.db.transaction():
            assert (
                store.db.execute("SELECT count(*) AS n FROM naver_news_outbox").fetchone()["n"] == 4
            )
    finally:
        with_client.close()


def test_transient_target_failure_does_not_block_other_targets(context):
    state, store, emit, logs = context
    failing = [True]
    calls = []

    def handle(request):
        calls.append(request.url.params["query"])
        if failing[0] and calls[-1].startswith("first-"):
            return httpx.Response(503)
        return httpx.Response(200, json=response())

    source = client(handle)
    try:
        result = collect_due(state, store, source, WatchSettings(), clock=lambda: NOW, emit=emit)
        assert result["failed"] == 1 and result["succeeded"] == 1 and len(calls) == 4
        assert state.due(NOW + timedelta(seconds=60))[0]["failures"] == 1
        failing[0] = False
        result = collect_due(
            state,
            store,
            source,
            WatchSettings(),
            clock=lambda: NOW + timedelta(seconds=60),
            emit=emit,
        )
        assert result["attempted"] == 1 and result["succeeded"] == 1
        assert state.next_due() == NOW + timedelta(seconds=600)
    finally:
        source.close()


def test_permanent_target_data_error_is_paused_and_explicitly_reset(context):
    state, store, emit, logs = context

    def handle(request):
        return (
            httpx.Response(200, json={"invalid": "private"})
            if request.url.params["query"].startswith("first-")
            else httpx.Response(200, json=response())
        )

    source = client(handle)
    try:
        result = collect_due(state, store, source, WatchSettings(), clock=lambda: NOW, emit=emit)
        assert result["failed"] == 1 and result["succeeded"] == 1
        assert not state.due(NOW + timedelta(seconds=60))
        state.register(NOW + timedelta(seconds=60), reset_errors=True)
        assert len(state.due(NOW + timedelta(seconds=60))) == 1
        assert "private" not in json.dumps(logs)
    finally:
        source.close()


def test_local_day_budget_pauses_without_an_http_request(context):
    state, store, emit, logs = context
    calls = []

    def reserve():
        raise NewsError("local-daily-budget")

    source = client(lambda request: calls.append(1), reserve)
    try:
        result = collect_due(state, store, source, WatchSettings(), clock=lambda: NOW, emit=emit)
        assert result["paused_until"] == datetime(2026, 12, 10, 15, tzinfo=UTC)
        assert result["attempted"] == 1 and not calls
    finally:
        source.close()


def test_source_commit_before_schedule_failure_is_replayed_idempotently(context, monkeypatch):
    state, store, emit, logs = context
    source = client(lambda request: httpx.Response(200, json=response()))
    original = state.succeeded

    def failed(*args):
        raise psycopg.OperationalError("private-storage-failure")

    monkeypatch.setattr(state, "succeeded", failed)
    try:
        with pytest.raises(psycopg.OperationalError):
            collect_due(state, store, source, WatchSettings(), clock=lambda: NOW, emit=emit)
        monkeypatch.setattr(state, "succeeded", original)
        result = collect_due(state, store, source, WatchSettings(), clock=lambda: NOW, emit=emit)
        assert result["changed"] == 0 and result["events"] == 1
        with store.db.transaction():
            assert (
                store.db.execute("SELECT count(*) AS n FROM naver_news_outbox").fetchone()["n"] == 2
            )
    finally:
        source.close()


def test_provider_authentication_failure_stops_the_cycle(context):
    state, store, emit, logs = context
    source = client(lambda request: httpx.Response(401))
    try:
        with pytest.raises(NewsError, match="http-401"):
            collect_due(state, store, source, WatchSettings(), clock=lambda: NOW, emit=emit)
    finally:
        source.close()


def test_provider_quota_stops_all_targets_and_respects_retry_after(context):
    state, store, emit, logs = context
    calls = []

    def handle(request):
        calls.append(1)
        return httpx.Response(429, headers={"Retry-After": "1800"})

    source = client(handle)
    try:
        result = collect_due(state, store, source, WatchSettings(), clock=lambda: NOW, emit=emit)
        assert result["paused_until"] == NOW + timedelta(seconds=1800)
        assert result["attempted"] == 1 and len(calls) == 1
    finally:
        source.close()


def test_capped_results_do_not_advance_success_watermark(context):
    state, store, emit, logs = context

    def handle(request):
        row = response()["items"][0]
        items = [{**row, "originallink": f"https://example.test/capped/{i}"} for i in range(100)]
        return httpx.Response(200, json={"total": 101, "start": 1, "display": 100, "items": items})

    source = client(handle)
    try:
        result = collect_due(
            state, store, source, WatchSettings(max_pages=1), clock=lambda: NOW, emit=emit
        )
        assert result["capped"] == 2 and result["succeeded"] == 0
        with store.db.transaction():
            records = store.db.execute(
                "SELECT last_succeeded_at,coverage FROM naver_news_collection_state "
                "WHERE job_key=ANY(%s)",
                (state.keys,),
            ).fetchall()
            assert all(
                r["last_succeeded_at"] is None and r["coverage"] == "capped" for r in records
            )
    finally:
        source.close()
