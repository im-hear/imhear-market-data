"""Collect only configured KOSPI companies, keeping pagination and scope explicit."""

import json

import httpx
import pytest
from test_dart import DAY, KEY, Store, client, document, page_payload

from imhear_market_data.dart.client import DartError
from imhear_market_data.dart.worker import collect


class ScopedStore(Store):
    def complete(self, *args, **kwargs):
        self.completed.append((args, kwargs))


def test_kospi_request_and_target_filter_preserve_all_pages():
    calls = []

    def handle(request):
        calls.append(request)
        assert request.url.params.get("corp_cls") == "Y"
        number = int(request.url.params["page_no"])
        rows = (
            [document(corp_cls="Y").raw]
            if number == 2
            else [document(stock_code="123456", corp_cls="Y").raw]
        )
        return httpx.Response(200, json=page_payload(page_no=number, total_page=2, list=rows))

    store = ScopedStore()
    result = collect(client(handle), store, DAY, DAY, targets=frozenset({"005930"}))
    assert len(calls) == 2
    assert [doc.item.stock_code for doc in store.saved] == ["005930"]
    assert result == {"pages": 2, "observed": 2, "selected": 1, "changed": 1, "targetCount": 1}
    assert len(store.completed) == 1
    assert store.completed[0][1]["scope"].startswith("kospi:")


@pytest.mark.parametrize("market", ["K", "N", "E", "", None])
def test_wrong_or_missing_market_never_saves_or_advances_checkpoint(market):
    store = ScopedStore()
    source = client(
        lambda _: httpx.Response(200, json=page_payload(list=[document(corp_cls=market).raw]))
    )
    with pytest.raises(DartError):
        collect(source, store, DAY, DAY, targets=frozenset({"005930"}))
    assert not store.saved
    assert not store.completed


def test_changed_target_set_and_corporation_filter_have_separate_checkpoints():
    source = client(lambda _: httpx.Response(200, json={"status": "013"}))
    store = ScopedStore()
    for codes, corp in [({"005930"}, ""), ({"005930", "000660"}, ""), ({"005930"}, "00126380")]:
        collect(source, store, DAY, DAY, targets=frozenset(codes), corp_code=corp)
    scopes = [kwargs["scope"] for _, kwargs in store.completed]
    assert len(set(scopes)) == 3
    assert all(len("dart:" + scope) <= 96 for scope in scopes)


def test_filtered_page_failure_does_not_advance_checkpoint():
    def handle(request):
        if request.url.params["page_no"] == "2":
            return httpx.Response(200, json={"status": "010"})
        return httpx.Response(
            200, json=page_payload(total_page=2, list=[document(corp_cls="Y").raw])
        )

    store = ScopedStore()
    with pytest.raises(DartError):
        collect(client(handle), store, DAY, DAY, targets=frozenset({"005930"}))
    assert len(store.saved) == 1
    assert not store.completed


@pytest.mark.parametrize(
    "data",
    [
        [],
        [{"stockCode": "005930", "name": "test"}] * 2,
        [{"stockCode": 5930, "name": "test"}],
        [{"stockCode": "invalid", "name": "test"}],
    ],
)
def test_invalid_target_file_fails_before_database_or_api_access(tmp_path, monkeypatch, data):
    from imhear_market_data.dart import __main__ as cli

    path = tmp_path / "targets.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    monkeypatch.setenv("DART_API_KEY", KEY)
    monkeypatch.setattr(cli, "connect", lambda: pytest.fail("Invalid scope reached database"))
    monkeypatch.setattr(cli, "DartClient", lambda _: pytest.fail("Invalid scope reached provider"))
    assert cli.main(["collect", "--targets", str(path), "--once"]) == 2


def test_default_cli_collects_fifty_targets_and_waits_five_minutes(monkeypatch):
    from imhear_market_data.dart import __main__ as cli

    calls, closed, delays = [], [], []

    class DB:
        def close(self):
            closed.append(True)

    def run(*args, **kwargs):
        calls.append(kwargs)
        return {"pages": 1, "observed": 0, "selected": 0, "changed": 0, "targetCount": 50}

    def sleep(delay):
        delays.append(delay)
        raise KeyboardInterrupt

    monkeypatch.setenv("DART_API_KEY", KEY)
    monkeypatch.setattr(cli, "connect", DB)
    monkeypatch.setattr(cli, "collect", run)
    monkeypatch.setattr(cli.time, "sleep", sleep)
    assert cli.main(["collect"]) == 0
    assert delays == [300]
    assert closed == [True]
    assert len(calls[0]["targets"]) == 50
    assert {"005930", "000660", "005380", "105560"} <= calls[0]["targets"]


def test_custom_targets_are_loaded_and_order_does_not_change_scope(tmp_path):
    from imhear_market_data.dart.targets import load_targets

    path = tmp_path / "targets.json"
    rows = [
        {"stockCode": "005930", "name": "삼성전자"},
        {"stockCode": "000660", "name": "SK하이닉스"},
    ]
    source = client(lambda _: httpx.Response(200, json={"status": "013"}))
    store = ScopedStore()
    for ordered in [rows, rows[::-1]]:
        path.write_text(json.dumps(ordered), encoding="utf-8")
        collect(source, store, DAY, DAY, targets=load_targets(path))
    assert store.completed[0] == store.completed[1]
