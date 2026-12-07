import asyncio
from datetime import date

import httpx
import pytest

from imhear_market_data.kiwoom_rest import KiwoomRest


def execute(monkeypatch, handler, callback):
    monkeypatch.setenv("KIWOOM_APP_KEY", "placeholder")
    monkeypatch.setenv("KIWOOM_APP_SECRET", "placeholder")

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            api = KiwoomRest("paper", client)

            async def no_wait():
                pass

            monkeypatch.setattr(api, "_throttle", no_wait)
            return await callback(api)

    return asyncio.run(run())


def token():
    return httpx.Response(
        200, json={"return_code": 0, "token": "fake", "expires_dt": "20991231000000"}
    )


def test_token_reuse_post_headers_and_pagination(monkeypatch):
    calls = []

    def handler(request):
        calls.append(request)
        if request.url.path == "/oauth2/token":
            return token()
        assert request.method == "POST"
        assert request.headers["api-id"] == "ka10080"
        assert request.headers["authorization"] == "Bearer fake"
        second = request.headers.get("next-key") == "page2"
        return httpx.Response(
            200,
            headers={"cont-yn": "N" if second else "Y", "next-key": "" if second else "page2"},
            json={
                "return_code": 0,
                "stk_cd": "005930",
                "stk_min_pole_chart_qry": [{"cntr_tm": "20261207090000"}],
            },
        )

    result = execute(monkeypatch, handler, lambda api: api.minutes("005930", date(2026, 12, 7)))
    assert len(result) == 2
    assert len([r for r in calls if r.url.path == "/oauth2/token"]) == 1


def test_repeated_page_key_is_rejected(monkeypatch):
    def handler(request):
        if request.url.path == "/oauth2/token":
            return token()
        return httpx.Response(
            200,
            headers={"cont-yn": "Y", "next-key": "same"},
            json={"return_code": 0, "stk_cd": "005930", "stk_min_pole_chart_qry": []},
        )

    with pytest.raises(ValueError, match="continuation"):
        execute(monkeypatch, handler, lambda api: api.minutes("005930", date(2026, 12, 7)))


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(302),
        httpx.Response(200, json={"return_code": 3, "return_msg": "secret-body"}),
        httpx.Response(200, content=b"x" * (1024 * 1024 + 1)),
    ],
)
def test_auth_failures_are_bounded_and_redacted(monkeypatch, response):
    with pytest.raises((ValueError, RuntimeError)) as exc:
        execute(monkeypatch, lambda r: response, lambda api: api.stock_info("005930"))
    assert "secret-body" not in str(exc.value)


def test_wrong_symbol_and_unknown_operation_rejected(monkeypatch):
    def handler(request):
        if request.url.path == "/oauth2/token":
            return token()
        return httpx.Response(200, json={"return_code": 0, "stk_cd": "000660"})

    with pytest.raises(ValueError, match="symbol"):
        execute(monkeypatch, handler, lambda api: api.stock_info("005930"))
    with pytest.raises(ValueError, match="read-only"):
        execute(monkeypatch, handler, lambda api: api.query("kt10000", {}))


def test_minute_pagination_stops_after_requested_day(monkeypatch):
    calls = []

    def handler(request):
        if request.url.path == "/oauth2/token":
            return token()
        calls.append(request)
        return httpx.Response(
            200,
            headers={"cont-yn": "Y", "next-key": "older"},
            json={
                "return_code": 0,
                "stk_cd": "005930",
                "stk_min_pole_chart_qry": [
                    {"cntr_tm": "20261207090000"},
                    {"cntr_tm": "20261204153000"},
                ],
            },
        )

    result = execute(monkeypatch, handler, lambda api: api.minutes("005930", date(2026, 12, 7)))
    assert len(result) == 1
    assert len(calls) == 1


def test_expired_token_refreshes_and_read_retry_is_bounded(monkeypatch):
    auth, reads = [], []

    async def sleep(_):
        pass

    monkeypatch.setattr(asyncio, "sleep", sleep)

    def handler(request):
        if request.url.path == "/oauth2/token":
            auth.append(request)
            return token()
        reads.append(request)
        if len(reads) < 3:
            return httpx.Response(503)
        return httpx.Response(200, json={"return_code": 0, "stk_cd": "005930"})

    async def work(api):
        await api.price("005930")
        api.expires_at = 0
        await api.price("005930")

    execute(monkeypatch, handler, work)
    assert len(auth) == 2 and len(reads) == 4


def test_page_limit_and_invalid_order_fail_closed(monkeypatch):
    counter = [0]

    def handler(request):
        if request.url.path == "/oauth2/token":
            return token()
        counter[0] += 1
        return httpx.Response(
            200,
            headers={"cont-yn": "Y", "next-key": str(counter[0])},
            json={"return_code": 0, "list": []},
        )

    with pytest.raises(ValueError, match="page limit"):
        execute(
            monkeypatch,
            handler,
            lambda api: api.pages("ka10099", {"mrkt_tp": "0"}, "list", max_pages=2),
        )
    assert counter[0] == 2


def test_daily_range_filters_sorts_and_preserves_raw(monkeypatch):
    def handler(request):
        if request.url.path == "/oauth2/token":
            return token()
        assert request.headers["api-id"] == "ka10081"
        import json

        assert json.loads(request.content)["upd_stkpc_tp"] == "0"
        return httpx.Response(
            200,
            json={
                "return_code": 0,
                "stk_cd": "005930",
                "stk_dt_pole_chart_qry": [
                    {"dt": "20261207"},
                    {"dt": "20261204"},
                    {"dt": "20261203"},
                ],
            },
        )

    result = execute(
        monkeypatch, handler, lambda api: api.daily("005930", date(2026, 12, 4), date(2026, 12, 7))
    )
    assert [r["dt"] for r in result["rows"]] == ["20261204", "20261207"]
    assert result["adjusted"] is False
    assert len(result["pages"][0]["stk_dt_pole_chart_qry"]) == 3


def test_minute_query_on_holiday_keeps_latest_provider_day(monkeypatch):
    requests = []

    def handler(request):
        if request.url.path == "/oauth2/token":
            return token()
        requests.append(request)
        second = len(requests) == 2
        rows = (
            [{"cntr_tm": "20261204150000"}]
            if not second
            else [{"cntr_tm": "20261204090000"}, {"cntr_tm": "20261203153000"}]
        )
        return httpx.Response(
            200,
            headers={"cont-yn": "Y", "next-key": str(len(requests))},
            json={"return_code": 0, "stk_cd": "005930", "stk_min_pole_chart_qry": rows},
        )

    result = execute(monkeypatch, handler, lambda api: api.minutes("005930", date(2026, 12, 5)))
    assert len(result) == 2
