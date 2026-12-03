"""KRX subscription with bounded retries and a credential-free capture file."""

import asyncio
import json
import logging
import os
import time
from datetime import UTC, datetime

import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from imhear_market_data.settings import ENDPOINTS
from imhear_market_data.ticks import parse_frame

LOGGER = logging.getLogger(__name__)


async def approval(environment: str) -> str:
    key, secret = os.getenv("KIS_APP_KEY"), os.getenv("KIS_APP_SECRET")
    if not key or not secret:
        raise ValueError("Set KIS_APP_KEY and KIS_APP_SECRET in the local environment")
    async with httpx.AsyncClient(timeout=15, follow_redirects=False) as client:
        response = await client.post(
            ENDPOINTS[environment][0] + "/oauth2/Approval",
            json={
                "grant_type": "client_credentials",
                "appkey": key,
                "secretkey": secret,
            },
        )
    if response.status_code != 200:
        raise RuntimeError(f"KIS approval failed with HTTP {response.status_code}")
    token = response.json().get("approval_key")
    if not isinstance(token, str) or not token:
        raise RuntimeError("KIS approval response missing key")
    return token


async def collect(
    environment, symbols, sender, capture, max_trades=0, max_reconnects=10, subscription_timeout=15
):
    def journal(kind, **fields):
        capture.write(
            json.dumps(
                {
                    "kind": kind,
                    "at": datetime.now(UTC).isoformat(),
                    "environment": environment,
                    "symbols": symbols,
                    **fields,
                }
            )
            + "\n"
        )
        capture.flush()
        # Flush Python buffers and persist files before Kafka publication.
        if hasattr(capture, "fileno"):
            import io

            try:
                descriptor = capture.fileno()
            except io.UnsupportedOperation:
                pass
            else:
                os.fsync(descriptor)

    journal("sessionStart", recovery="unverified")
    token = await approval(environment)
    token_at = time.monotonic()
    failures = 0
    received = 0
    while failures < max_reconnects:
        if time.monotonic() - token_at > 23 * 3600:
            token = await approval(environment)
            token_at = time.monotonic()
        try:
            async with connect(
                ENDPOINTS[environment][1],
                ping_interval=None,
                open_timeout=15,
                close_timeout=5,
                max_size=1024 * 1024,
                max_queue=16,
            ) as websocket:
                for symbol in symbols:
                    await websocket.send(
                        json.dumps(
                            {
                                "header": {
                                    "approval_key": token,
                                    "custtype": "P",
                                    "tr_type": "1",
                                    "content-type": "utf-8",
                                },
                                "body": {"input": {"tr_id": "H0STCNT0", "tr_key": symbol}},
                            }
                        )
                    )
                    await asyncio.sleep(0.1)
                approved = set()
                approval_deadline = time.monotonic() + subscription_timeout
                while True:
                    timeout = 90
                    if approved != set(symbols):
                        timeout = approval_deadline - time.monotonic()
                        if timeout <= 0:
                            raise TimeoutError("Incomplete subscription acknowledgements")
                    message = await asyncio.wait_for(websocket.recv(), timeout=timeout)
                    if not isinstance(message, str):
                        raise ValueError("Unexpected binary KIS frame")
                    if message.startswith("{"):
                        control = json.loads(message)
                        header = control.get("header", {})
                        if header.get("tr_id") == "PINGPONG":
                            await websocket.pong(message.encode())
                            continue
                        body = control.get("body", {})
                        if body.get("rt_cd") != "0":
                            raise RuntimeError(
                                "KIS subscription rejected; check environment and key"
                            )
                        if header.get("tr_key") in symbols:
                            approved.add(header["tr_key"])
                        LOGGER.info("subscription_ack count=%d", len(approved))
                        continue
                    now = datetime.now(UTC)
                    if not message.startswith("0|H0STCNT0|"):
                        raise ValueError("Unsupported KIS data frame")
                    journal("frame", receivedAt=now.isoformat(), frame=message)
                    trades = parse_frame(message, f"live-{environment}", now)
                    if any(t.symbol not in symbols for t in trades):
                        raise ValueError("Received unsubscribed symbol")
                    await asyncio.to_thread(
                        sender.send_many, [(t.symbol, t.wire()) for t in trades]
                    )
                    received += len(trades)
                    if approved == set(symbols):
                        failures = 0
                    LOGGER.info("trades_received total=%d", received)
                    if max_trades and received >= max_trades:
                        return
        except (ConnectionClosed, OSError, TimeoutError):
            failures += 1
            journal("connectionGap", attempt=failures, recovery="unverified")
            LOGGER.warning(
                "connection_gap at=%s attempt=%d recovery=unverified",
                datetime.now(UTC).isoformat(),
                failures,
            )
            if failures < max_reconnects:
                await asyncio.sleep(min(2**failures, 30))
    raise RuntimeError("KIS reconnect attempts exhausted; inspect recorded collection gaps")
