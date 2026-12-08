from datetime import UTC, datetime

import pytest

from imhear_market_data.rest_snapshot import minute_query_time, normalize


@pytest.mark.parametrize(
    ("instant", "expected"),
    [
        ("2026-12-07T01:12:34+00:00", "101200"),
        ("2026-12-07T06:30:00+00:00", "153000"),
        ("2026-12-07T08:00:00+00:00", "153000"),
        ("2026-12-06T15:00:00+00:00", "000000"),
    ],
)
def test_minute_query_never_uses_future_korean_time(instant, expected):
    assert minute_query_time(datetime.fromisoformat(instant)) == expected


def test_minute_query_requires_timezone():
    with pytest.raises(ValueError, match="Timezone"):
        minute_query_time(datetime(2026, 12, 7))


def responses():
    return (
        {"output": {"stck_prpr": "190900", "stck_shrn_iscd": "005930"}},
        {
            "output2": [
                {
                    "stck_bsop_date": "20261204",
                    "stck_cntg_hour": "153000",
                    "stck_oprc": "188800",
                    "stck_hgpr": "188800",
                    "stck_lwpr": "188800",
                    "stck_prpr": "188800",
                    "cntg_vol": "0",
                }
            ]
        },
    )


def test_rest_price_has_no_invented_trade_time_and_keeps_zero_volume_bar():
    price, minutes = responses()
    quote, bars = normalize("paper", "005930", price, minutes, datetime(2026, 12, 5, tzinfo=UTC))
    assert quote["eventTime"] is None
    assert quote["price"] == "190900"
    assert quote["chartAsOf"] == "2026-12-04T06:30:00Z"
    assert quote["source"] == "kis-rest-price"
    assert bars[0]["volume"] == 0
    assert bars[0]["start"] == "2026-12-04T06:30:00Z"
    assert bars[0]["source"] == "kis-rest-minute"


def test_rejects_invalid_ohlc_before_any_storage():
    price, minutes = responses()
    minutes["output2"][0]["stck_hgpr"] = "1"
    with pytest.raises(ValueError):
        normalize("paper", "005930", price, minutes, datetime.now(UTC))
