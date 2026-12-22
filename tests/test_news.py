from datetime import UTC, datetime, timedelta

import httpx
import pytest

from imhear_market_data.news.client import Document, NewsClient, NewsError, Page
from imhear_market_data.news.worker import collect

NOW = datetime(2026, 12, 8, 5, tzinfo=UTC)


def item(**changes):
    return {
        "title": "<b>삼성전자</b> &amp; 실적",
        "description": "공식 발표 <b>요약</b>",
        "originallink": "https://example.test/article?id=1",
        "link": "https://n.news.naver.com/article/1",
        "pubDate": "Tue, 08 Dec 2026 14:00:00 +0900",
        **changes,
    }


def doc(**changes):
    return Document.parse(item(**changes), NOW)


def client(handler, reserve=None):
    return NewsClient(
        "test-id",
        "test-secret",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep=lambda _: None,
        reserve=reserve,
    )


def payload(**changes):
    return {"total": 1, "start": 1, "display": 1, "items": [item()], **changes}


def test_current_api_hub_path_headers_and_timezone():
    def handle(request):
        assert request.url.host == "naverapihub.apigw.ntruss.com"
        assert request.url.path == "/search/v1/news"
        assert request.headers["X-NCP-APIGW-API-KEY-ID"] == "test-id"
        assert request.headers["X-NCP-APIGW-API-KEY"] == "test-secret"
        assert "X-Naver-Client-Id" not in request.headers
        assert request.url.params["sort"] == "date"
        return httpx.Response(200, json=payload())

    result = client(handle).page("삼성전자", 1)
    assert result.documents[0].published_at == NOW
    assert result.documents[0].payload()["summaryType"] == "provider-search-snippet"


def test_highlighting_is_not_a_revision_and_unsafe_markup_is_not_rendered_text():
    first = doc()
    other = doc(title="삼성전자 &amp; <b>실적</b>")
    assert first.identity == other.identity
    assert first.fingerprint == other.fingerprint
    assert first.fingerprint == doc(description="다른 검색어의 제공 요약").fingerprint
    unsafe = doc(
        title="<script>alert(1)</script>안전한 제목", description="<img src=x onerror=evil()>설명"
    )
    assert unsafe.content()["title"] == "안전한 제목"
    assert unsafe.content()["summary"] == "설명"
    assert doc(originallink="").identity != first.identity


@pytest.mark.parametrize(
    "changes",
    [
        {"originallink": "javascript:evil()"},
        {"link": "http://user:password@example.test/"},
        {"pubDate": "Tue, 08 Dec 2026 14:00:00"},
        {"title": "<script>only script</script>"},
        {"description": "x" * 20001},
    ],
)
def test_invalid_item_fails_whole_page(changes):
    with pytest.raises(NewsError, match="invalid-response"):
        client(lambda _: httpx.Response(200, json=payload(items=[item(**changes)]))).page(
            "삼성전자", 1
        )


@pytest.mark.parametrize("status", [401, 403, 429])
def test_auth_and_quota_errors_do_not_retry_or_echo_response(status):
    attempts = []

    def handle(request):
        attempts.append(request)
        return httpx.Response(status, json={"errorMessage": "test-secret"})

    with pytest.raises(NewsError) as failure:
        client(handle).page("삼성전자", 1)
    assert len(attempts) == 1
    assert "test-secret" not in str(failure.value)


def test_retry_reserves_budget_for_every_http_attempt():
    attempts = []
    reservations = []

    def handle(request):
        attempts.append(request)
        return httpx.Response(503 if len(attempts) < 3 else 200, json=payload())

    assert client(handle, lambda: reservations.append(1)).page("삼성전자", 1).total == 1
    assert len(attempts) == len(reservations) == 3


@pytest.mark.parametrize(
    "body", [payload(start=2), payload(total=-1), payload(items=[]), [], payload(display=101)]
)
def test_bad_pagination_never_becomes_success(body):
    with pytest.raises(NewsError):
        client(lambda _: httpx.Response(200, json=body)).page("삼성전자", 1)


class Store:
    def __init__(self):
        self.saved = []
        self.completed = []

    def save_page(self, documents, symbol, query):
        self.saved.extend(documents)
        return {"changed": len(documents), "events": len(documents)}

    def complete(self, *args):
        self.completed.append(args)


def test_cap_is_explicit_and_failed_next_page_does_not_complete():
    class Source:
        def page(self, query, start):
            if start > 1:
                raise NewsError("transport", retryable=True)
            return Page([doc(originallink=f"https://example.test/{i}") for i in range(100)], 10000)

    store = Store()
    result = collect(Source(), store, "005930", "삼성전자", NOW - timedelta(hours=48), max_pages=1)
    assert result["coverage"] == "capped"
    store = Store()
    with pytest.raises(NewsError):
        collect(Source(), store, "005930", "삼성전자", NOW - timedelta(hours=48))
    assert len(store.saved) == 100
    assert not store.completed


def test_cutoff_keeps_equal_timestamps_and_source_order():
    class Source:
        def page(self, query, start):
            return Page([doc(), doc(pubDate="Tue, 08 Dec 2026 13:59:59 +0900")], 200)

    store = Store()
    assert collect(Source(), store, "005930", "삼성전자", NOW)["coverage"] == "window"
    assert len(store.saved) == 1


def test_repeated_pages_are_not_a_complete_scan():
    class Source:
        def page(self, query, start):
            return Page([doc(originallink=f"https://example.test/{i}") for i in range(100)], 200)

    store = Store()
    with pytest.raises(NewsError, match="repeated-page"):
        collect(Source(), store, "005930", "삼성전자", NOW - timedelta(hours=1))
    assert not store.completed
