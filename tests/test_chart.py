from copy import deepcopy

import pytest

from imhear_market_data.chart import aggregate_bars


def test_sparse_minutes_keep_gap_and_revision_tracks_corrections():
    bars = [
        dict(
            start=f"2026-12-03T00:0{m}:00+00:00",
            intervalSeconds=60,
            source="kis-ticks",
            open=p,
            high=p,
            low=p,
            close=p,
            volume=1,
            version=1,
        )
        for m, p in [(0, "100"), (2, "110"), (5, "90")]
    ]
    original = deepcopy(bars)
    result = aggregate_bars(bars, 5)
    assert len(result) == 2
    assert (result[0]["open"], result[0]["close"], result[0]["volume"]) == ("100", "110", 2)
    assert result[0]["coverage"] == "unknown"
    assert bars == original
    bars[0]["version"] = 2
    assert aggregate_bars(bars, 5)[0]["revision"] != result[0]["revision"]
    with pytest.raises(ValueError):
        aggregate_bars(bars, 7)


def test_chart_range_must_cover_whole_requested_buckets():
    from datetime import datetime

    from imhear_market_data.chart import validate_range

    for start, end in [("00:02", "00:05"), ("00:00", "00:03")]:
        with pytest.raises(ValueError):
            validate_range(
                datetime.fromisoformat(f"2026-12-03T{start}:00+00:00"),
                datetime.fromisoformat(f"2026-12-03T{end}:00+00:00"),
                5,
            )
    validate_range(
        datetime.fromisoformat("2026-12-03T09:00:00+09:00"),
        datetime.fromisoformat("2026-12-03T10:00:00+09:00"),
        5,
    )
