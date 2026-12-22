"""Kiwoom market-only WebSocket session with bounded recovery and durable capture."""

import asyncio
import io
import json
import logging
import os
import time
from datetime import UTC, datetime

import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from imhear_market_data.kiwoom_rest import KiwoomRest, symbol_code
from imhear_market_data.kiwoom_ticks import parse_frame, session_date
from imhear_market_data.settings import KIWOOM_ENDPOINTS, live_dataset

STABLE_DELIVERY_SECONDS = 60


class SessionEnded(Exception):
    """A confirmed subscription ended before the WebSocket transport closed."""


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
        attempt = 0
        while attempt < max_reconnects:
            first_delivery = None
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
                        # Only the observed session-end notice after REG is retryable.
                        if kind == "SYSTEM" and state == "REAL" and control.get("code") == "R10001":
                            raise SessionEnded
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
                        # An ACK or one replayed batch alone cannot reset the retry budget.
                        if attempt:
                            delivered = time.monotonic()
                            if first_delivery is None:
                                first_delivery = delivered
                            elif delivered - first_delivery >= STABLE_DELIVERY_SECONDS:
                                attempt = 0
                        if max_trades and received >= max_trades:
                            record("sessionEnd", received=received)
                            return
            except (SessionEnded, ConnectionClosed, OSError, TimeoutError) as exc:
                reason = "R10001" if isinstance(exc, SessionEnded) else type(exc).__name__
                record("connectionGap", attempt=attempt + 1, reason=reason, recovery="unverified")
                logging.warning(
                    "kiwoom_connection_gap reason=%s attempt=%d limit=%d received=%d",
                    reason,
                    attempt + 1,
                    max_reconnects,
                    received,
                )
                attempt += 1
                if attempt < max_reconnects:
                    await backoff(min(2**attempt, 30))
            except Exception as exc:
                record("sessionEnd", received=received, reason=type(exc).__name__)
                raise
        record("sessionEnd", received=received, reason="attemptsExhausted")
        raise RuntimeError("Kiwoom reconnect attempts exhausted; inspect collection gaps")
