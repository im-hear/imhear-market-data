from datetime import UTC, datetime

import pytest

from imhear_market_data.ticks import parse_frame


def frame(*, count=1, price="70000", volume="3", cumulative="103", date="20261203"):
    fields = ["0"] * 47
    fields[0:3] = ["005930", "090001", price]
    fields[3] = "2"
    fields[12:14] = [volume, cumulative]
    fields[33] = date
    return f"0|H0STCNT0|{count:03d}|" + "^".join(fields * count)


def test_multiple_ticks_and_retry_identity():
    first = parse_frame(frame(count=2), "live-paper", datetime(2026, 12, 3, tzinfo=UTC))
    retry = parse_frame(frame(), "live-paper", datetime(2026, 12, 4, tzinfo=UTC))[0]
    assert len(first) == 2
    assert first[0].event_id == retry.event_id
    assert first[0].fingerprint == retry.fingerprint
    assert first[0].event_time.isoformat() == "2026-12-03T00:00:01+00:00"
    assert first[0].volume == 3
    assert first[0].cumulative_volume == 103


@pytest.mark.parametrize("kwargs", [{"date": ""}, {"price": "NaN"}, {"volume": "-1"}])
def test_invalid_source_rejected(kwargs):
    with pytest.raises(ValueError):
        parse_frame(frame(**kwargs), "live-paper", datetime.now(UTC))


def test_truncated_frame_rejected():
    with pytest.raises(ValueError):
        parse_frame(frame() + "^unexpected", "live-paper", datetime.now(UTC))


def test_changed_price_is_same_id_but_conflicting_content():
    first = parse_frame(frame(), "live-paper", datetime.now(UTC))[0]
    changed = parse_frame(frame(price="70001"), "live-paper", datetime.now(UTC))[0]
    assert first.event_id == changed.event_id
    assert first.fingerprint != changed.fingerprint


def test_legacy_field_layout_and_roundtrip():
    legacy = frame().rsplit("^", 1)[0]
    tick = parse_frame(legacy, "live-paper", datetime.now(UTC))[0]
    assert len(tick.raw_fields) == 46
    assert type(tick).from_wire(tick.wire()) == tick
