"""Read-only Kiwoom adapter. Credentials and upstream error bodies never escape."""

import asyncio
import json
import os
import re
import time
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import httpx

from imhear_market_data.settings import KIWOOM_ENDPOINTS

SEOUL = ZoneInfo("Asia/Seoul")
PATHS = {
    "ka10001": "/api/dostk/stkinfo",
    "ka10099": "/api/dostk/stkinfo",
    "ka10080": "/api/dostk/chart",
    "ka10081": "/api/dostk/chart",
}


def symbol_code(symbol):
    if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}", symbol):
        raise ValueError("Only six-digit KRX symbols are supported")
    return symbol


class KiwoomRest:
    def __init__(self, environment, client):
        if environment not in KIWOOM_ENDPOINTS:
            raise ValueError("Invalid Kiwoom environment")
        self.environment = environment
        self.base = KIWOOM_ENDPOINTS[environment][0]
        self.client = client
        self.token = None
        self.expires_at = 0
        self.last_request = 0
        self.lock = asyncio.Lock()

    async def _throttle(self):
        # Shared by authentication and reads within this client, not across processes.
        await asyncio.sleep(max(0, self.last_request + 1.1 - time.monotonic()))
        self.last_request = time.monotonic()

    async def _post(self, path, body, headers, *, retry=False):
        attempts = 3 if retry else 1
        for attempt in range(attempts):
            await self._throttle()
            try:
                async with self.client.stream(
                    "POST",
                    self.base + path,
                    json=body,
                    headers=headers,
                    timeout=15,
                    follow_redirects=False,
                ) as response:
                    if response.status_code == 429 or 500 <= response.status_code < 600:
                        if attempt + 1 < attempts:
                            await asyncio.sleep(2**attempt)
                            continue
                    if response.status_code != 200:
                        raise RuntimeError("Kiwoom HTTP request rejected")
                    data = bytearray()
                    async for chunk in response.aiter_bytes():
                        data.extend(chunk)
                        if len(data) > 1024 * 1024:
                            raise ValueError("Kiwoom response exceeds limit")
                    try:
                        value = json.loads(data)
                    except (ValueError, UnicodeError):
                        raise ValueError("Invalid Kiwoom JSON") from None
                    if not isinstance(value, dict) or type(value.get("return_code")) is not int:
                        raise ValueError("Invalid Kiwoom response envelope")
                    if value["return_code"] != 0:
                        raise RuntimeError("Kiwoom API rejected request")
                    return value, response.headers
            except httpx.TransportError:
                if attempt + 1 == attempts:
                    raise RuntimeError("Kiwoom transport failed") from None
                await asyncio.sleep(2**attempt)
        raise RuntimeError("Kiwoom request attempts exhausted")

    async def _token(self):
        if self.token and time.monotonic() < self.expires_at:
            return self.token
        key, secret = os.getenv("KIWOOM_APP_KEY"), os.getenv("KIWOOM_APP_SECRET")
        if not key or not secret:
            raise ValueError("Set KIWOOM_APP_KEY and KIWOOM_APP_SECRET")
        data, _ = await self._post(
            "/oauth2/token",
            {"grant_type": "client_credentials", "appkey": key, "secretkey": secret},
            {},
        )
        token = data.get("token")
        try:
            expires = datetime.strptime(data["expires_dt"], "%Y%m%d%H%M%S").replace(tzinfo=SEOUL)
        except (KeyError, TypeError, ValueError):
            raise ValueError("Invalid token expiry") from None
        lifetime = (expires - datetime.now(UTC)).total_seconds() - 60
        if not isinstance(token, str) or not token or len(token) > 8192 or lifetime <= 0:
            raise ValueError("Invalid token or expiry")
        self.token = token
        self.expires_at = time.monotonic() + min(lifetime, 86400 - 60)
        return token

    async def access_token(self):
        async with self.lock:
            return await self._token()

    async def query(self, api_id, body, continuation=None):
        if api_id not in PATHS:
            raise ValueError("Only read-only market APIs are permitted")
        async with self.lock:
            token = await self._token()
            headers = {
                "authorization": f"Bearer {token}",
                "api-id": api_id,
                "content-type": "application/json;charset=UTF-8",
            }
            if continuation:
                headers.update({"cont-yn": "Y", "next-key": continuation})
            return await self._post(PATHS[api_id], body, headers, retry=True)

    async def pages(
        self, api_id, body, rows_key, *, symbol=None, max_pages=20, cutoff=None, latest_day=False
    ):
        if not 1 <= max_pages <= 100:
            raise ValueError("Invalid page limit")
        result, seen, continuation, count = [], set(), None, 0
        previous_time = None
        effective_lower_bound = None
        for _ in range(max_pages):
            data, headers = await self.query(api_id, body, continuation)
            if symbol is not None and data.get("stk_cd") != symbol:
                raise ValueError("Source symbol mismatch")
            rows = data.get(rows_key)
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise ValueError("Invalid Kiwoom rows")
            count += len(rows)
            if count > 20000:
                raise ValueError("Kiwoom row limit exceeded")
            result.append(data)
            if cutoff is not None:
                field, lower_bound, fmt = cutoff
                for row in rows:
                    try:
                        stamp = datetime.strptime(row[field], fmt)
                    except (KeyError, TypeError, ValueError):
                        raise ValueError("Invalid chart timestamp") from None
                    if effective_lower_bound is None:
                        effective_lower_bound = (
                            min(lower_bound, stamp.date()) if latest_day else lower_bound
                        )
                    if latest_day and stamp.date() > lower_bound:
                        raise ValueError("Chart date exceeds query date")
                    if previous_time is not None and stamp > previous_time:
                        raise ValueError("Chart pages must be newest first")
                    previous_time = stamp
                if rows and previous_time.date() < effective_lower_bound:
                    return result
            flag = headers.get("cont-yn", "N")
            if flag == "N":
                return result
            continuation = headers.get("next-key")
            if flag != "Y" or not continuation or len(continuation) > 256 or continuation in seen:
                raise ValueError("Invalid or repeated continuation key")
            seen.add(continuation)
        raise ValueError("Kiwoom page limit exceeded; query not complete")

    async def price(self, symbol):
        symbol_code(symbol)
        data, _ = await self.query("ka10001", {"stk_cd": symbol})
        if data.get("stk_cd") != symbol:
            raise ValueError("Source symbol mismatch")
        return data

    async def minutes(self, symbol, base_date, *, since=None):
        symbol_code(symbol)
        return await self.pages(
            "ka10080",
            {
                "stk_cd": symbol,
                "tic_scope": "1",
                "upd_stkpc_tp": "0",
                "base_dt": base_date.strftime("%Y%m%d"),
            },
            "stk_min_pole_chart_qry",
            symbol=symbol,
            cutoff=("cntr_tm", since or base_date, "%Y%m%d%H%M%S"),
            latest_day=since is None,
        )

    async def stock_info(self, symbol):
        return {
            "source": "kiwoom-rest-stock-info",
            "environment": self.environment,
            "symbol": symbol,
            "fetchedAt": datetime.now(UTC).isoformat(),
            "response": await self.price(symbol),
        }

    async def stock_list(self, market):
        if market not in {"0", "10"}:
            raise ValueError("Only KOSPI/KOSDAQ lists are supported")
        pages = await self.pages("ka10099", {"mrkt_tp": market}, "list")
        return {
            "source": "kiwoom-rest-stock-list",
            "environment": self.environment,
            "fetchedAt": datetime.now(UTC).isoformat(),
            "market": market,
            "pages": pages,
        }

    async def daily(self, symbol, start: date, end: date):
        symbol_code(symbol)
        if start > end or (end - start).days > 90:
            raise ValueError("Query one inclusive window of at most 90 days")
        pages = await self.pages(
            "ka10081",
            {"stk_cd": symbol, "base_dt": end.strftime("%Y%m%d"), "upd_stkpc_tp": "0"},
            "stk_dt_pole_chart_qry",
            symbol=symbol,
            cutoff=("dt", start, "%Y%m%d"),
        )
        rows = {}
        for page in pages:
            for row in page["stk_dt_pole_chart_qry"]:
                day = datetime.strptime(row["dt"], "%Y%m%d").date()
                if start <= day <= end:
                    if row["dt"] in rows and rows[row["dt"]] != row:
                        raise ValueError("Conflicting daily rows")
                    rows[row["dt"]] = row
        return {
            "source": "kiwoom-rest-daily",
            "environment": self.environment,
            "symbol": symbol,
            "fetchedAt": datetime.now(UTC).isoformat(),
            "start": start.isoformat(),
            "end": end.isoformat(),
            "adjusted": False,
            "rows": [rows[k] for k in sorted(rows)],
            "pages": pages,
        }
