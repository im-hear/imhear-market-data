"""Kiwoom market-only WebSocket session with bounded recovery and durable capture."""

import asyncio
import io
import json
import os
import time
from datetime import UTC, datetime

import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from imhear_market_data.kiwoom_rest import KiwoomRest, symbol_code
from imhear_market_data.kiwoom_ticks import parse_frame, session_date
from imhear_market_data.settings import KIWOOM_ENDPOINTS, live_dataset


async def backoff(seconds):
    await asyncio.sleep(seconds)


def journal(capture, environment, symbols, business_date, kind, **fields):
    capture.write(
        json.dumps(
            {
                "kind": kind,
                "at": datetime.now(UTC).isoformat(),
                "provider": "kiwoom",
                "environment": environment,
                "symbols": symbols,
                "businessDate": business_date.isoformat(),
                **fields,
            }
        )
        + "\n"
    )
    capture.flush()
    try:
        descriptor = capture.fileno()
    except (AttributeError, io.UnsupportedOperation):
        return
    os.fsync(descriptor)


async def collect(
    environment,
    symbols,
    sender,
    capture,
    business_date,
    max_trades=0,
    max_reconnects=10,
    subscription_timeout=15,
):
    dataset = live_dataset("kiwoom", environment)
    if (
        not 1 <= len(symbols) <= 10
        or len(set(symbols)) != len(symbols)
        or max_trades < 0
        or max_reconnects < 1
        or subscription_timeout <= 0
    ):
        raise ValueError("Invalid collection bounds")
    for symbol in symbols:
        symbol_code(symbol)
    session_date(datetime.now(UTC), business_date)

    def record(kind, **fields):
        journal(capture, environment, symbols, business_date, kind, **fields)

    record("sessionStart", recovery="unverified", dateBasis="operator-confirmed")
    received = 0
    async with httpx.AsyncClient() as client:
        api = KiwoomRest(environment, client)
        for attempt in range(max_reconnects):
            session_date(datetime.now(UTC), business_date)
            token = await api.access_token()
            try:
                async with connect(
                    KIWOOM_ENDPOINTS[environment][1],
                    ping_interval=None,
                    open_timeout=15,
                    close_timeout=5,
                    max_size=1024 * 1024,
                    max_queue=16,
                ) as ws:
                    await ws.send(json.dumps({"trnm": "LOGIN", "token": token}))
                    state = "LOGIN"
                    deadline = time.monotonic() + subscription_timeout
                    while True:
                        session_date(datetime.now(UTC), business_date)
                        timeout = 90 if state == "REAL" else deadline - time.monotonic()
                        if timeout <= 0:
                            raise TimeoutError("Kiwoom control acknowledgement timed out")
                        message = await asyncio.wait_for(ws.recv(), timeout=timeout)
                        if not isinstance(message, str) or len(message.encode()) > 1024 * 1024:
                            raise ValueError("Invalid WebSocket frame")
                        control = json.loads(message)
                        if not isinstance(control, dict):
                            raise ValueError("Invalid WebSocket envelope")
                        kind = control.get("trnm")
                        if kind == "PING":
                            await ws.send(message)
                            continue
                        if kind in {"LOGIN", "REG"}:
                            if (
                                kind != state
                                or type(control.get("return_code")) is not int
                                or control["return_code"] != 0
                            ):
                                raise RuntimeError("Kiwoom authentication/subscription rejected")
                            if kind == "LOGIN":
                                await ws.send(
                                    json.dumps(
                                        {
                                            "trnm": "REG",
                                            "grp_no": "1",
                                            "refresh": "1",
                                            "data": [{"item": symbols, "type": ["0B"]}],
                                        }
                                    )
                                )
                                state = "REG"
                                deadline = time.monotonic() + subscription_timeout
                            else:
                                state = "REAL"
                            continue
                        if kind != "REAL" or state != "REAL":
                            raise ValueError("Unexpected WebSocket message or state")
                        now = datetime.now(UTC)
                        record("frame", receivedAt=now.isoformat(), frame=message)
                        trades = parse_frame(message, dataset, now, business_date)
                        if any(t.symbol not in symbols for t in trades):
                            raise ValueError("Unsubscribed symbol")
                        await asyncio.to_thread(
                            sender.send_many, [(t.symbol, t.wire()) for t in trades]
                        )
                        received += len(trades)
                        if max_trades and received >= max_trades:
                            record("sessionEnd", received=received)
                            return
            except (ConnectionClosed, OSError, TimeoutError):
                record("connectionGap", attempt=attempt + 1, recovery="unverified")
                if attempt + 1 < max_reconnects:
                    await backoff(min(2 ** (attempt + 1), 30))
        raise RuntimeError("Kiwoom reconnect attempts exhausted; inspect collection gaps")
