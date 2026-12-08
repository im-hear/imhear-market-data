import asyncio
import io
import json
from datetime import datetime

import pytest
from test_kiwoom_ticks import DAY, NOW, frame

from imhear_market_data import kiwoom_collector as collector


class Socket:
    def __init__(self, messages):
        self.messages = iter(messages)
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def send(self, message):
        self.sent.append(json.loads(message))

    async def recv(self):
        value = next(self.messages, TimeoutError())
        if isinstance(value, Exception):
            raise value
        return json.dumps(value) if isinstance(value, dict) else value


class Sink:
    def __init__(self):
        self.messages = []

    def send_many(self, messages):
        self.messages.extend(messages)


def setup(monkeypatch, sockets):
    async def token(self):
        return "private-token"

    monkeypatch.setattr(collector.KiwoomRest, "access_token", token)
    sequence = iter(sockets)
    monkeypatch.setattr(collector, "connect", lambda *a, **kw: next(sequence))

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW

    monkeypatch.setattr(collector, "datetime", Clock)

    async def sleep(_):
        pass

    monkeypatch.setattr(collector, "backoff", sleep)


def test_login_reg_ping_capture_and_reconnect(monkeypatch):
    a = Socket(
        [{"trnm": "LOGIN", "return_code": 0}, {"trnm": "REG", "return_code": 0}, TimeoutError()]
    )
    b = Socket(
        [
            {"trnm": "PING"},
            {"trnm": "LOGIN", "return_code": 0},
            {"trnm": "REG", "return_code": 0},
            frame(),
        ]
    )
    setup(monkeypatch, [a, b])
    sink, capture = Sink(), io.StringIO()
    asyncio.run(collector.collect("paper", ["005930"], sink, capture, DAY, max_trades=1))
    assert [x["trnm"] for x in b.sent] == ["LOGIN", "PING", "REG"]
    assert b.sent[-1]["data"] == [{"item": ["005930"], "type": ["0B"]}]
    assert len(sink.messages) == 1
    assert "private-token" not in capture.getvalue()
    records = [json.loads(x) for x in capture.getvalue().splitlines()]
    assert any(x["kind"] == "connectionGap" for x in records)
    record = next(x for x in records if x["kind"] == "frame")
    assert record["businessDate"] == "2026-12-07"
    assert record["provider"] == "kiwoom"


@pytest.mark.parametrize(
    "messages",
    [
        [{"trnm": "LOGIN", "return_code": 1, "return_msg": "private-error"}],
        [{"trnm": "LOGIN", "return_code": 0}, {"trnm": "REG", "return_code": 1}],
        [frame()],
    ],
)
def test_control_failures_publish_nothing(monkeypatch, messages):
    setup(monkeypatch, [Socket(messages)])
    sink, capture = Sink(), io.StringIO()
    with pytest.raises((RuntimeError, ValueError)) as exc:
        asyncio.run(collector.collect("paper", ["005930"], sink, capture, DAY, max_reconnects=1))
    assert sink.messages == []
    assert "private-error" not in str(exc.value) + capture.getvalue()


def test_date_mismatch_fails_before_authentication(monkeypatch):
    from datetime import date

    setup(monkeypatch, [])
    with pytest.raises(ValueError, match="date"):
        asyncio.run(collector.collect("paper", ["005930"], None, io.StringIO(), date(2026, 12, 6)))
