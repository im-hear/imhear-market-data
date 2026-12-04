"""Bounded, read-only KIS REST queries; history is not execution backfill."""

import asyncio
import json
import os
import re
import time
from datetime import UTC, date, datetime

from imhear_market_data.settings import ENDPOINTS


async def bounded_json(client, method, url, **kwargs):
    async with client.stream(method, url, timeout=15, follow_redirects=False, **kwargs) as response:
        if response.status_code != 200:
            raise RuntimeError(f"KIS request failed with HTTP {response.status_code}")
        body = bytearray()
        async for chunk in response.aiter_bytes():
            body.extend(chunk)
            if len(body) > 1024 * 1024:
                raise ValueError("KIS response exceeds 1 MiB")
    result = json.loads(body)
    if not isinstance(result, dict):
        raise ValueError("KIS response must be an object")
    return result


class KisRest:
    def __init__(self, environment, client):
        self.environment = environment
        self.base = ENDPOINTS[environment][0]
        self.client = client
        self.token = None
        self.expires_at = 0
        self.last_request = 0

    async def _query(self, path, tr_id, params):
        key, secret = os.getenv("KIS_APP_KEY"), os.getenv("KIS_APP_SECRET")
        if not key or not secret:
            raise ValueError("Set KIS_APP_KEY and KIS_APP_SECRET")
        if not self.token or time.monotonic() >= self.expires_at:
            auth = await bounded_json(
                self.client,
                "POST",
                self.base + "/oauth2/tokenP",
                json={"grant_type": "client_credentials", "appkey": key, "appsecret": secret},
            )
            token = auth.get("access_token")
            if not isinstance(token, str) or not token:
                raise RuntimeError("KIS token response missing access token")
            self.token = token
            self.expires_at = time.monotonic() + max(0, min(int(auth["expires_in"]), 86400) - 60)
        # Conservative single-process throttle, not a claim about account-wide limits.
        await asyncio.sleep(max(0, self.last_request + 1 - time.monotonic()))
        self.last_request = time.monotonic()
        data = await bounded_json(
            self.client,
            "GET",
            self.base + path,
            params=params,
            headers={
                "authorization": f"Bearer {self.token}",
                "appkey": key,
                "appsecret": secret,
                "tr_id": tr_id,
                "custtype": "P",
            },
        )
        if data.get("rt_cd") != "0":
            raise RuntimeError("KIS query rejected; check API availability and credentials")
        return data

    @staticmethod
    def _symbol(symbol):
        if not re.fullmatch(r"[0-9]{6}", symbol):
            raise ValueError("Only six-digit KRX stock symbols are supported")

    async def daily(self, symbol: str, start: date, end: date):
        self._symbol(symbol)
        if start > end or (end - start).days > 90:
            raise ValueError("Query one inclusive window of at most 90 days")
        data = await self._query(
            "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
            "FHKST03010100",
            {
                "FID_COND_MRKT_DIV_CODE": "J",
                "FID_INPUT_ISCD": symbol,
                "FID_INPUT_DATE_1": start.strftime("%Y%m%d"),
                "FID_INPUT_DATE_2": end.strftime("%Y%m%d"),
                "FID_PERIOD_DIV_CODE": "D",
                "FID_ORG_ADJ_PRC": "1",
            },
        )
        if not isinstance(data.get("output2"), list) or len(data["output2"]) > 100:
            raise ValueError("Unexpected daily history response")
        return {
            "source": "kis-rest-daily",
            "environment": self.environment,
            "symbol": symbol,
            "fetchedAt": datetime.now(UTC).isoformat(),
            "start": start.isoformat(),
            "end": end.isoformat(),
            "adjusted": False,
            "response": data,
        }

    async def stock_info(self, symbol: str):
        self._symbol(symbol)
        if self.environment != "real":
            raise ValueError("Stock information lookup requires real; paper support is unverified")
        data = await self._query(
            "/uapi/domestic-stock/v1/quotations/search-stock-info",
            "CTPF1002R",
            {"PRDT_TYPE_CD": "300", "PDNO": symbol},
        )
        if not isinstance(data.get("output"), dict):
            raise ValueError("Unexpected stock information response")
        return {
            "source": "kis-rest-stock-info",
            "environment": self.environment,
            "symbol": symbol,
            "fetchedAt": datetime.now(UTC).isoformat(),
            "response": data,
        }
