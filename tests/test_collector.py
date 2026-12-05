import asyncio
import io
import json
from types import SimpleNamespace

import pytest
from test_ticks import frame

from imhear_market_data import collector


class Socket:
    def __init__(self, messages):
        self.messages = iter(messages)
        self.pongs = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def send(self, message):
        pass

    async def recv(self):
        await asyncio.sleep(0.001)
        return next(self.messages, '{"header":{"tr_id":"PINGPONG"}}')

    async def pong(self, message):
        self.pongs += 1


def setup(monkeypatch, messages):
    async def approve(environment):
        return "test-placeholder"

    socket = Socket(messages)
    monkeypatch.setattr(collector, "approval", approve)
    monkeypatch.setattr(collector, "connect", lambda *args, **kwargs: socket)
    return socket


def test_partial_subscription_times_out_despite_heartbeats(monkeypatch):
    socket = setup(
        monkeypatch, [json.dumps({"header": {"tr_key": "005930"}, "body": {"rt_cd": "0"}})]
    )
    # Windows 이벤트 루프의 타이머 해상도와 구독 제한 시간 검증을 분리한다.
    elapsed = [0.0]
    monkeypatch.setattr(collector, "time", SimpleNamespace(monotonic=lambda: elapsed[0]))

    async def receive():
        elapsed[0] += 0.25
        return next(socket.messages, '{"header":{"tr_id":"PINGPONG"}}')

    monkeypatch.setattr(socket, "recv", receive)
    with pytest.raises(RuntimeError, match="reconnect"):
        asyncio.run(
            collector.collect(
                "paper",
                ["005930", "000660"],
                None,
                io.StringIO(),
                max_reconnects=1,
                subscription_timeout=1,
            )
        )
    assert socket.pongs > 0


def test_capture_excludes_control_and_publishes_ticks(monkeypatch):
    setup(
        monkeypatch, [json.dumps({"header": {"tr_key": "005930"}, "body": {"rt_cd": "0"}}), frame()]
    )

    class Sink:
        messages = []

        def send_many(self, messages):
            self.messages.extend(messages)

    sink, capture = Sink(), io.StringIO()
    asyncio.run(collector.collect("paper", ["005930"], sink, capture, max_trades=1))
    assert len(sink.messages) == 1
    assert "test-placeholder" not in capture.getvalue()
    assert json.loads(capture.getvalue().splitlines()[-1])["frame"].startswith("0|H0STCNT0")


def test_gap_journal_survives_exhausted_reconnect(monkeypatch):
    setup(monkeypatch, [])
    journal = io.StringIO()
    with pytest.raises(RuntimeError, match="reconnect"):
        asyncio.run(
            collector.collect(
                "paper", ["005930"], None, journal, max_reconnects=1, subscription_timeout=0.01
            )
        )
    records = [json.loads(line) for line in journal.getvalue().splitlines()]
    assert records[0]["kind"] == "sessionStart"
    assert records[-1]["kind"] == "connectionGap"
    assert records[-1]["recovery"] == "unverified"
    assert records[-1]["symbols"] == ["005930"]


def test_approval_rejects_oversized_body(monkeypatch):
    import httpx

    monkeypatch.setenv("KIS_APP_KEY", "placeholder")
    monkeypatch.setenv("KIS_APP_SECRET", "placeholder")
    original = httpx.AsyncClient
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"approval_key": "x" * (1024 * 1024)})
    )
    monkeypatch.setattr(
        collector.httpx, "AsyncClient", lambda **kwargs: original(transport=transport, **kwargs)
    )
    with pytest.raises(ValueError, match="exceeds"):
        asyncio.run(collector.approval("paper"))
