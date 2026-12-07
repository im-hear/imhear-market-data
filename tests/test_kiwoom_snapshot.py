from datetime import UTC, datetime

import pytest

from imhear_market_data.kiwoom_snapshot import normalize

NOW = datetime(2026, 12, 7, 0, 1, tzinfo=UTC)
PRICE = {"return_code": 0, "stk_cd": "005930", "cur_prc": "-70000"}
ROW = {
    "cntr_tm": "20261207090000",
    "cur_prc": "-70000",
    "open_pric": "+69900",
    "high_pric": "+70100",
    "low_pric": "-69800",
    "trde_qty": "0",
}


def pages(*rows):
    return [{"stk_cd": "005930", "stk_min_pole_chart_qry": list(rows)}]


def test_rest_keeps_unknown_time_zero_volume_and_deduplicates():
    quote, bars = normalize("paper", "005930", PRICE, pages(ROW, ROW), NOW)
    assert quote["dataset"] == "live-kiwoom-paper"
    assert quote["source"] == "kiwoom-rest-price"
    assert quote["price"] == "70000"
    assert quote["eventTime"] is None
    assert quote["chartAsOf"] == "2026-12-07T00:00:00Z"
    assert len(bars) == 1
    assert bars[0]["volume"] == 0
    assert bars[0]["source"] == "kiwoom-rest-minute"
    assert bars[0]["open"] == "69900"


@pytest.mark.parametrize(
    "row",
    [
        dict(ROW, cntr_tm="20261207090200"),
        dict(ROW, trde_qty="-1"),
        dict(ROW, low_pric="80000"),
        dict(ROW, cur_prc="NaN"),
    ],
)
def test_bad_candles_are_rejected(row):
    with pytest.raises(ValueError):
        normalize("paper", "005930", PRICE, pages(row), NOW)


def test_conflicting_page_boundary_is_not_silently_overwritten():
    with pytest.raises(ValueError, match="Conflicting"):
        normalize("paper", "005930", PRICE, pages(ROW, dict(ROW, trde_qty="1")), NOW)


def test_previous_day_preserved_and_wrong_symbol_rejected():
    _, bars = normalize("paper", "005930", PRICE, pages(dict(ROW, cntr_tm="20261204090000")), NOW)
    assert bars[0]["start"] == "2026-12-04T00:00:00Z"
    with pytest.raises(ValueError, match="symbol"):
        normalize("paper", "005930", dict(PRICE, stk_cd="000660"), pages(ROW), NOW)
