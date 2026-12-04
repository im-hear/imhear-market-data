import asyncio
import json
from datetime import date

import httpx
import pytest


def test_daily_query_keeps_source_response_and_reuses_token(monkeypatch):
    from imhear_market_data.rest import KisRest

    monkeypatch.setenv("KIS_APP_KEY", "placeholder-key")
    monkeypatch.setenv("KIS_APP_SECRET", "placeholder-secret")
    calls = []

    def response(request):
        calls.append(request)
        if request.url.path == "/oauth2/tokenP":
            return httpx.Response(200, json={"access_token": "fake-token", "expires_in": 86400})
        assert request.headers["tr_id"] == "FHKST03010100"
        assert request.url.params["FID_ORG_ADJ_PRC"] == "1"
        return httpx.Response(
            200,
            json={
                "rt_cd": "0",
                "output1": {},
                "output2": [{"stck_bsop_date": "20261202", "stck_clpr": "70000"}],
            },
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            api = KisRest("paper", client)
            first = await api.daily("005930", date(2026, 12, 1), date(2026, 12, 3))
            await api.daily("005930", date(2026, 12, 1), date(2026, 12, 3))
            assert first["source"] == "kis-rest-daily"
            assert first["response"]["output2"][0]["stck_clpr"] == "70000"
            assert "fake-token" not in json.dumps(first)

    asyncio.run(run())
    assert len([r for r in calls if r.url.path == "/oauth2/tokenP"]) == 1


def test_rest_failure_does_not_expose_provider_error_or_secret(monkeypatch):
    from imhear_market_data.rest import KisRest

    monkeypatch.setenv("KIS_APP_KEY", "placeholder-key")
    monkeypatch.setenv("KIS_APP_SECRET", "placeholder-secret")

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    200, json={"msg1": "secret-provider-body", "rt_cd": "1"}
                )
            )
        ) as client:
            with pytest.raises(RuntimeError) as error:
                await KisRest("paper", client).daily("005930", date(2026, 12, 1), date(2026, 12, 3))
            assert "secret-provider-body" not in str(error.value)

    asyncio.run(run())


def test_stock_info_is_separate_and_paper_does_not_authenticate(monkeypatch):
    from imhear_market_data.rest import KisRest

    monkeypatch.setenv("KIS_APP_KEY", "placeholder-key")
    monkeypatch.setenv("KIS_APP_SECRET", "placeholder-secret")
    calls = []

    def response(request):
        calls.append(request)
        if request.url.path == "/oauth2/tokenP":
            return httpx.Response(200, json={"access_token": "fake", "expires_in": 86400})
        assert request.headers["tr_id"] == "CTPF1002R"
        assert request.url.params["PDNO"] == "005930"
        return httpx.Response(200, json={"rt_cd": "0", "output": {"pdno": "005930"}})

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            with pytest.raises(ValueError):
                await KisRest("paper", client).stock_info("005930")
            assert calls == []
            result = await KisRest("real", client).stock_info("005930")
            assert result["response"]["output"]["pdno"] == "005930"

    asyncio.run(run())


def test_redirect_and_oversized_response_rejected():
    from imhear_market_data.rest import bounded_json

    async def run():
        for response in [
            httpx.Response(302, headers={"location": "https://example.com"}),
            httpx.Response(200, content=b"x" * (1024 * 1024 + 1)),
        ]:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(lambda r, response=response: response)
            ) as client:
                with pytest.raises((ValueError, RuntimeError)):
                    await bounded_json(client, "GET", "https://example.com")

    asyncio.run(run())
