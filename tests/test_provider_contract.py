from datetime import UTC, datetime

import pytest
from test_ticks import frame

from imhear_market_data.broker import topic
from imhear_market_data.chart import aggregate_bars
from imhear_market_data.ticks import Tick, parse_frame


def test_provider_namespace_isolates_event_topic_and_cache():
    from imhear_market_data.quote_cache import cache_key

    old = parse_frame(frame(), "live-paper", datetime.now(UTC))[0]
    new = Tick(**{**old.model_dump(), "dataset": "live-kiwoom-paper"})
    assert new.event_id != old.event_id
    assert topic(new.dataset) == "imhear.live-kiwoom-paper.ticks.v1"
    assert cache_key(new.dataset, new.symbol) != cache_key(old.dataset, old.symbol)
    assert Tick.from_wire(old.wire()) == old
    assert Tick.from_wire(new.wire()) == new


def test_kis_parser_cannot_label_data_as_kiwoom():
    with pytest.raises(ValueError):
        parse_frame(frame(), "live-kiwoom-paper", datetime.now(UTC))


def test_aggregation_keeps_source_and_rejects_mixed_sources():
    bar = dict(
        start="2026-12-07T00:00:00+00:00",
        intervalSeconds=60,
        open="100",
        close="100",
        high="100",
        low="100",
        volume=1,
        version=1,
        source="kiwoom-ticks",
    )
    assert aggregate_bars([bar], 5)[0]["source"] == "kiwoom-ticks"
    with pytest.raises(ValueError):
        aggregate_bars([bar, {**bar, "source": "kis-ticks"}], 5)


def test_provider_config_explicit_and_legacy_compatible(monkeypatch):
    from imhear_market_data.settings import environment, live_dataset, provider

    monkeypatch.delenv("MARKET_PROVIDER", raising=False)
    monkeypatch.setenv("KIS_ENV", "paper")
    assert provider() == "kis"
    assert environment() == "paper"
    monkeypatch.setenv("MARKET_PROVIDER", "kiwoom")
    monkeypatch.delenv("KIWOOM_ENV", raising=False)
    with pytest.raises(ValueError):
        environment()
    monkeypatch.setenv("KIWOOM_ENV", "paper")
    assert live_dataset(provider(), environment()) == "live-kiwoom-paper"
