import asyncio
import json
from datetime import date
from types import SimpleNamespace

import pytest
from test_kiwoom_ticks import DAY, NOW, frame

from imhear_market_data import cli, rest_snapshot


def test_capture_roundtrip_uses_recorded_date_and_provider(tmp_path):
    path = tmp_path / "capture.jsonl"
    path.write_text(
        json.dumps(
            {
                "kind": "frame",
                "provider": "kiwoom",
                "environment": "paper",
                "businessDate": DAY.isoformat(),
                "receivedAt": NOW.isoformat(),
                "frame": frame(),
            }
        )
        + "\n"
    )
    ticks = list(cli.captured_ticks(path, "paper", "kiwoom"))
    assert ticks[0].dataset == "live-kiwoom-paper"
    assert ticks[0].event_time.date() == DAY
    with pytest.raises(ValueError, match="provider"):
        list(cli.captured_ticks(path, "paper", "kis"))


def test_collect_requires_date_before_opening_kafka(monkeypatch, tmp_path):
    monkeypatch.setenv("MARKET_PROVIDER", "kiwoom")
    monkeypatch.setenv("KIWOOM_ENV", "paper")

    def forbidden(*a, **kw):
        pytest.fail("Kafka must not open before validation")

    monkeypatch.setattr(cli, "Sender", forbidden)
    args = cli.parser().parse_args(
        ["collect", "--symbols", "005930", "--capture", str(tmp_path / "x")]
    )
    with pytest.raises(ValueError, match="business-date"):
        cli.run(args)


def test_collect_routes_to_kiwoom_and_namespace(monkeypatch, tmp_path):
    monkeypatch.setenv("MARKET_PROVIDER", "kiwoom")
    monkeypatch.setenv("KIWOOM_ENV", "paper")
    sent = []
    monkeypatch.setattr(cli, "Sender", lambda topic: sent.append(topic))

    async def collect(env, symbols, sender, capture, business_date, max_trades=0):
        assert business_date == date(2026, 12, 7)

    monkeypatch.setattr(cli, "collect_kiwoom", collect)
    args = cli.parser().parse_args(
        [
            "collect",
            "--symbols",
            "005930",
            "--capture",
            str(tmp_path / "x"),
            "--business-date",
            "2026-12-07",
        ]
    )
    cli.run(args)
    assert sent == ["imhear.live-kiwoom-paper.ticks.v1"]


def test_snapshot_routes_without_kis_requests(monkeypatch):
    from datetime import datetime

    from test_kiwoom_snapshot import NOW as snapshot_time

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return snapshot_time

    monkeypatch.setattr(rest_snapshot, "datetime", Clock)
    from test_kiwoom_snapshot import PRICE, ROW, pages

    async def price(symbol):
        return PRICE

    async def minutes(symbol, day):
        return pages(ROW)

    api = SimpleNamespace(price=price, minutes=minutes)
    quote, bars = asyncio.run(rest_snapshot.fetch_snapshot(api, "paper", "005930", "kiwoom"))
    assert quote["source"] == "kiwoom-rest-price"
