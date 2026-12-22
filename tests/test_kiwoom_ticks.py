import json
from datetime import UTC, date, datetime, timedelta

import pytest

from imhear_market_data.kiwoom_ticks import parse_frame
from imhear_market_data.ticks import Tick

NOW = datetime(2026, 12, 7, 0, 0, 2, tzinfo=UTC)
DAY = date(2026, 12, 7)


def frame(**values):
    return json.dumps(
        {
            "trnm": "REAL",
            "data": [
                {
                    "type": "0B",
                    "item": "005930",
                    "values": {
                        "20": "090001",
                        "10": "-70000",
                        "15": "-3",
                        "13": "103",
                        "9081": "KRX",
                        **values,
                    },
                }
            ],
        }
    )


def test_signed_trade_and_original_identity():
    tick = parse_frame(frame(), "live-kiwoom-paper", NOW, DAY)[0]
    again = parse_frame(frame(), "live-kiwoom-paper", NOW + timedelta(seconds=1), DAY)[0]
    assert str(tick.price) == "70000"
    assert tick.volume == 3
    assert tick.event_time.isoformat() == "2026-12-07T00:00:01+00:00"
    assert tick.event_id == again.event_id
    assert tick.fingerprint == again.fingerprint
    assert Tick.from_wire(tick.wire()) == tick
    assert "-3" in tick.raw_fields[0]
    changed = parse_frame(frame(**{"10": "+70001"}), "live-kiwoom-paper", NOW, DAY)[0]
    assert changed.event_id == tick.event_id
    assert changed.fingerprint != tick.fingerprint


def test_blank_price_sign_keeps_original_row_in_mixed_batch():
    batch = json.loads(frame())
    row = json.loads(frame(**{"10": " 30350", "13": "105", "15": "-2"}))["data"][0]
    batch["data"].append(row)
    first, second = parse_frame(json.dumps(batch), "live-kiwoom-paper", NOW, DAY)
    assert (first.price, second.price, second.volume) == (70000, 30350, 2)
    assert json.loads(second.raw_fields[0]) == row
    assert Tick.from_wire(second.wire()) == second


@pytest.mark.parametrize("price", [" 0", "  123", " +123", "123 ", "\t123", " 12 3", " "])
def test_only_one_blank_sign_is_allowed_for_price(price):
    with pytest.raises(ValueError):
        parse_frame(frame(**{"10": price}), "live-kiwoom-paper", NOW, DAY)


def test_documented_krx_exchange_name_is_accepted():
    tick = parse_frame(frame(**{"9081": "KRX"}), "live-kiwoom-paper", NOW, DAY)[0]
    assert tick.market == "KRX"
    assert tick.symbol == "005930"


@pytest.mark.parametrize("exchange", ["NXT", "1", "2", "", None])
def test_unsupported_exchange_values_are_rejected(exchange):
    with pytest.raises(ValueError, match="KRX exchange"):
        parse_frame(frame(**{"9081": exchange}), "live-kiwoom-paper", NOW, DAY)


@pytest.mark.parametrize(
    "values",
    [{"10": "NaN"}, {"15": "0"}, {"13": "2"}, {"20": "090003"}, {"9081": "2"}, {"20": "9:00"}],
)
def test_invalid_trade_rejected(values):
    with pytest.raises(ValueError):
        parse_frame(frame(**values), "live-kiwoom-paper", NOW, DAY)


def test_explicit_date_and_namespace_are_required():
    for dataset, day in [("live-paper", DAY), ("live-kiwoom-paper", date(2026, 12, 6))]:
        with pytest.raises(ValueError):
            parse_frame(frame(), dataset, NOW, day)


def test_batch_validation_and_canonical_json():
    message = json.loads(frame())
    message["data"] *= 2
    assert len(parse_frame(json.dumps(message), "live-kiwoom-paper", NOW, DAY)) == 2
    first = parse_frame(json.dumps(message), "live-kiwoom-paper", NOW, DAY)[0]
    reordered = parse_frame(json.dumps(message, sort_keys=True), "live-kiwoom-paper", NOW, DAY)[0]
    assert first.fingerprint == reordered.fingerprint
    message["data"][0]["type"] = "00"
    with pytest.raises(ValueError):
        parse_frame(json.dumps(message), "live-kiwoom-paper", NOW, DAY)
