import json

import httpx
import pytest
from test_news import payload

from imhear_market_data.news.client import NewsClient, NewsError, Page


def test_retry_after_is_respected_and_long_provider_wait_stops():
    waits, calls = [], []

    def handle(request):
        calls.append(request)
        return (
            httpx.Response(503, headers={"Retry-After": "7"})
            if len(calls) == 1
            else httpx.Response(200, json=payload())
        )

    client = NewsClient(
        "test-id",
        "test-secret",
        client=httpx.Client(transport=httpx.MockTransport(handle)),
        sleep=waits.append,
    )
    assert client.page("test", 1).total == 1
    assert any(delay >= 7 for delay in waits)
    calls.clear()

    def long_wait(request):
        calls.append(request)
        return httpx.Response(503, headers={"Retry-After": "3600"})

    client = NewsClient(
        "test-id",
        "test-secret",
        client=httpx.Client(transport=httpx.MockTransport(long_wait)),
        sleep=lambda _: None,
    )
    with pytest.raises(NewsError) as failure:
        client.page("test", 1)
    assert not failure.value.retryable
    assert len(calls) == 1


def test_transport_failure_retains_internal_cause_without_public_message():
    cause = httpx.ConnectError("test-private-request")

    def handle(request):
        raise cause

    client = NewsClient(
        "test-id",
        "test-secret",
        client=httpx.Client(transport=httpx.MockTransport(handle)),
        sleep=lambda _: None,
    )
    with pytest.raises(NewsError) as failure:
        client.page("test", 1)
    assert failure.value.__cause__ is cause
    assert "test-private-request" not in str(failure.value)


def test_first_target_success_does_not_reset_second_target_failure_budget(monkeypatch, tmp_path):
    from imhear_market_data.news import __main__ as cli

    attempts, sleeps = [], []

    class DB:
        def close(self):
            pass

    class Store:
        def __init__(self, db):
            pass

        def save_page(self, docs, symbol, query):
            return {"changed": 0, "events": 0}

        def complete(self, *args):
            pass

    class Source:
        def __init__(self, *args, **kwargs):
            pass

        def close(self):
            pass

        def page(self, query, start):
            if query == "second":
                attempts.append(1)
                raise NewsError("transport", retryable=True)
            return Page([], 0)

    def sleep(delay):
        sleeps.append(delay)
        if len(sleeps) > 5:
            raise AssertionError("Partial success caused an unlimited retry loop")

    targets = tmp_path / "targets.json"
    targets.write_text(
        json.dumps(
            [{"symbol": "005930", "query": "first"}, {"symbol": "000660", "query": "second"}]
        )
    )
    monkeypatch.setattr(cli, "connect", DB)
    monkeypatch.setattr(cli, "NewsStore", Store)
    monkeypatch.setattr(cli, "NewsClient", Source)
    monkeypatch.setattr(cli.time, "sleep", sleep)
    assert cli.main(["collect", "--targets", str(targets)]) == 2
    assert len(attempts) == 4
    assert len(sleeps) == 3
