import io
import json
import zipfile
from datetime import UTC, date, datetime

import httpx
import pytest

from imhear_market_data.dart.client import DartClient, DartError, Disclosure, Document, Page
from imhear_market_data.dart.worker import collect

KEY = "a" * 40
DAY = date(2026, 12, 7)


def item(**changes):
    return {
        "rcept_no": "20261207000001",
        "corp_code": "00126380",
        "stock_code": "005930",
        "corp_name": "테스트회사",
        "report_nm": "사업보고서",
        "rcept_dt": "20261207",
        **changes,
    }


def document(**changes):
    raw = item(**changes)
    return Document(Disclosure.model_validate(raw), raw, datetime(2026, 12, 7, tzinfo=UTC))


def client(handler):
    return DartClient(
        KEY, client=httpx.Client(transport=httpx.MockTransport(handler)), sleep=lambda _: None
    )


def page_payload(**changes):
    return {"status": "000", "page_no": 1, "total_page": 1, "list": [item()], **changes}


def test_source_identity_precision_and_correction_request():
    def handle(request):
        assert request.url.host == "opendart.fss.or.kr"
        assert request.url.params["crtfc_key"] == KEY
        assert request.url.params["last_reprt_at"] == "N"
        assert request.url.params["bgn_de"] == request.url.params["end_de"] == "20261207"
        return httpx.Response(200, json=page_payload())

    result = client(handle).page(DAY, 1)
    event = result.documents[0].event(1)
    assert event["eventId"] == "dart:20261207000001:1"
    assert event["symbol"] == "005930"
    assert event["publishedAt"] is None
    assert event["publishedDate"] == "2026-12-07"
    assert event["timePrecision"] == "date"
    assert KEY not in json.dumps(event)


@pytest.mark.parametrize("status", ["010", "011", "012", "020", "100", "901"])
def test_terminal_provider_error_has_no_secret_or_provider_message(status):
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, json={"status": status, "message": KEY})

    with pytest.raises(DartError) as failure:
        client(handle).page(DAY, 1)
    assert failure.value.code == status
    assert not failure.value.retryable
    assert KEY not in str(failure.value)
    assert len(requests) == 1


def test_http_and_application_retries_are_bounded():
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(503 if len(calls) < 3 else 200, json=page_payload())

    assert client(handle).page(DAY, 1).total_pages == 1
    assert len(calls) == 3


def test_mixed_transport_and_maintenance_failures_share_page_attempt_limit():
    calls = []

    def handle(request):
        calls.append(request)
        if len(calls) in {1, 2, 4, 5}:
            return httpx.Response(503)
        return httpx.Response(200, json={"status": "800"})

    with pytest.raises(DartError):
        client(handle).page(DAY, 1)
    assert len(calls) == 3


def test_http_quota_stops_without_retry():
    calls = []

    def handle(request):
        calls.append(request)
        return httpx.Response(429, headers={"Retry-After": "3600"})

    with pytest.raises(DartError) as failure:
        client(handle).page(DAY, 1)
    assert not failure.value.retryable
    assert len(calls) == 1


def test_provider_retry_after_is_respected_and_long_wait_stops():
    waits, calls = [], []

    def handle(request):
        calls.append(request)
        return (
            httpx.Response(503, headers={"Retry-After": "7"})
            if len(calls) == 1
            else httpx.Response(200, json=page_payload())
        )

    source = DartClient(
        KEY, client=httpx.Client(transport=httpx.MockTransport(handle)), sleep=waits.append
    )
    assert source.page(DAY, 1).total_pages == 1
    assert any(wait >= 7 for wait in waits)
    calls.clear()

    def long_wait(request):
        calls.append(request)
        return httpx.Response(503, headers={"Retry-After": "3600"})

    with pytest.raises(DartError) as failure:
        client(long_wait).page(DAY, 1)
    assert not failure.value.retryable
    assert len(calls) == 1


def test_transport_error_keeps_internal_cause_without_printing_request():
    cause = httpx.ConnectError("test-private-request")

    def handle(request):
        raise cause

    with pytest.raises(DartError) as failure:
        client(handle).page(DAY, 1)
    assert failure.value.__cause__ is cause
    assert "test-private-request" not in str(failure.value)


def test_application_maintenance_retries_remain_bounded():
    calls = []

    def maintenance(request):
        calls.append(request)
        return httpx.Response(200, json={"status": "800", "message": KEY})

    with pytest.raises(DartError, match="800"):
        client(maintenance).page(DAY, 1)
    assert len(calls) == 3


def test_empty_first_page_is_not_an_error_but_missing_later_page_is():
    c = client(lambda _: httpx.Response(200, json={"status": "013"}))
    assert c.page(DAY, 1) == Page([], 0)
    with pytest.raises(DartError, match="page-disappeared"):
        c.page(DAY, 2)


@pytest.mark.parametrize(
    "payload",
    [
        [],
        {"status": KEY},
        page_payload(page_no=2),
        page_payload(list=[]),
        page_payload(list=[item(rcept_dt="20261208")]),
        page_payload(list=[item(stock_code="invalid")]),
    ],
)
def test_invalid_response_does_not_become_empty_success(payload):
    with pytest.raises(DartError):
        client(lambda _: httpx.Response(200, json=payload)).page(DAY, 1)


def test_response_limit_and_redirect_do_not_leak_credentials():
    with pytest.raises(DartError, match="response-too-large"):
        client(lambda _: httpx.Response(200, content=b"x" * 2_000_001)).page(DAY, 1)
    with pytest.raises(DartError, match="http-302"):
        client(lambda _: httpx.Response(302, headers={"Location": "http://127.0.0.1/"})).page(
            DAY, 1
        )


def zipped(xml, name="CORPCODE.xml"):
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(name, xml)
    return result.getvalue()


def test_corporation_zip_maps_leading_zero_codes_and_rejects_entities():
    xml = (
        "<result><list><corp_code>00126380</corp_code><stock_code>005930</stock_code>"
        "<corp_name>삼성전자</corp_name><modify_date>20261207</modify_date></list></result>"
    )
    rows = client(lambda _: httpx.Response(200, content=zipped(xml))).corporations()
    assert rows[0]["stock_code"] == "005930"
    assert rows[0]["corp_code"] == "00126380"
    alpha = xml.replace("005930", "00088K")
    assert (
        client(lambda _: httpx.Response(200, content=zipped(alpha))).corporations()[0]["stock_code"]
        == "00088K"
    )
    assert Disclosure.model_validate(item(stock_code="00088K")).stock_code == "00088K"
    for data in [
        zipped(xml, "../CORPCODE.xml"),
        zipped("<!DOCTYPE result><result/>"),
        zipped("<!DOCTYPE result><result/>".encode("utf-16")),
        b"invalid",
    ]:
        with pytest.raises(DartError, match="invalid-corporations"):
            client(lambda _, body=data: httpx.Response(200, content=body)).corporations()


class Store:
    def __init__(self):
        self.saved = []
        self.completed = []

    def save_page(self, docs):
        self.saved.extend(docs)
        return len(docs)

    def complete(self, *args, **kwargs):
        self.completed.append((*args, kwargs))


def test_page_failure_preserves_documents_but_does_not_advance_checkpoint():
    class Source:
        def page(self, day, number, corp, *, corp_cls):
            assert corp_cls == "Y"
            if number == 2:
                raise DartError("800", retryable=True)
            return Page([document()], 2)

    store = Store()
    with pytest.raises(DartError):
        collect(Source(), store, DAY, DAY)
    assert len(store.saved) == 1
    assert store.completed == []


def test_page_cap_never_reports_complete_and_retry_starts_from_first_page():
    calls = []

    class Source:
        def page(self, day, number, corp, *, corp_cls):
            assert corp_cls == "Y"
            calls.append(number)
            return Page([document()], 2)

    store = Store()
    with pytest.raises(DartError, match="page-limit"):
        collect(Source(), store, DAY, DAY, max_pages=1)
    assert not store.completed
    assert collect(Source(), store, DAY, DAY)["pages"] == 2
    assert calls == [1, 1, 2]
    assert store.completed == [(DAY, DAY, "", {"scope": "kospi:all:all"})]


def test_cli_keeps_admin_alive_until_topic_futures_finish(monkeypatch):
    import weakref

    import confluent_kafka.admin

    from imhear_market_data import broker
    from imhear_market_data.dart import __main__ as cli

    class Admin:
        def __init__(self, config):
            pass

        def create_topics(self, topics, request_timeout):
            owner = weakref.ref(self)

            class Future:
                def result(self):
                    assert owner() is not None

            return {"topic": Future()}

    class DB:
        def close(self):
            pass

    class Sink:
        def __init__(self, db):
            pass

        def publish(self, sender):
            return 0

    monkeypatch.setattr(confluent_kafka.admin, "AdminClient", Admin)
    monkeypatch.setattr(broker, "Sender", lambda _: object())
    monkeypatch.setattr(cli, "connect", DB)
    monkeypatch.setattr(cli, "DartStore", Sink)
    assert cli.main(["publish", "--create-topic", "--once"]) == 0


def test_known_text_field_rejects_nul_at_parser_boundary():
    with pytest.raises(ValueError):
        document(report_nm="before\x00after")
