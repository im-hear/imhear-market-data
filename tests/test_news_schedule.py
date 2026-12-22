from datetime import UTC, datetime, timedelta

import pytest

from imhear_market_data.news.scheduler import WatchSettings, next_midnight, next_tick, retry_at

NOW = datetime(2026, 12, 10, 14, 59, tzinfo=UTC)


def test_ticks_start_every_ten_minutes_and_skip_missed_ticks():
    assert next_tick(NOW, NOW + timedelta(seconds=30), 600) == NOW + timedelta(seconds=600)
    assert next_tick(NOW, NOW + timedelta(seconds=1300), 600) == NOW + timedelta(seconds=1800)


def test_retry_burst_is_bounded_then_regular_polling_resumes():
    settings = WatchSettings()
    assert [(retry_at(NOW, n, settings) - NOW).total_seconds() for n in range(1, 6)] == [
        60,
        120,
        240,
        600,
        600,
    ]
    assert retry_at(NOW, 1, WatchSettings(max_retries=0)) == NOW + timedelta(seconds=600)


def test_day_budget_resumes_at_korean_midnight():
    assert next_midnight(NOW) == datetime(2026, 12, 10, 15, tzinfo=UTC)
    assert next_midnight(datetime(2026, 12, 10, 15, tzinfo=UTC)) == datetime(
        2026, 12, 11, 15, tzinfo=UTC
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"interval": 0},
        {"interval": float("nan")},
        {"daily_budget": 25001},
        {"lookback_hours": 0},
        {"max_pages": 11},
        {"max_retries": -1},
    ],
)
def test_invalid_settings_fail_before_io(kwargs):
    with pytest.raises(ValueError):
        WatchSettings(**kwargs)
