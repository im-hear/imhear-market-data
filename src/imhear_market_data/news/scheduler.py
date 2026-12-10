"""Finite scheduling policy; timestamps are UTC, budget resets use the Korean date."""

import math
from dataclasses import dataclass
from datetime import UTC, timedelta
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class WatchSettings:
    interval: float = 600
    lookback_hours: int = 2
    max_pages: int = 10
    daily_budget: int = 20000
    max_retries: int = 3

    def __post_init__(self):
        if (
            not math.isfinite(self.interval)
            or not 1 <= self.interval <= 86400
            or not 1 <= self.lookback_hours <= 504
            or not 1 <= self.max_pages <= 10
            or not 1 <= self.daily_budget <= 25000
            or not 0 <= self.max_retries <= 10
        ):
            raise ValueError("Invalid news watch settings")


def next_tick(start, finished, interval):
    if (
        start.tzinfo is None
        or finished.tzinfo is None
        or not math.isfinite(interval)
        or interval <= 0
    ):
        raise ValueError("Aware timestamps and positive interval required")
    ticks = max(1, math.floor(max(0, (finished - start).total_seconds()) / interval) + 1)
    return (start + timedelta(seconds=ticks * interval)).astimezone(UTC)


def retry_at(now, failures, settings):
    if failures < 1 or now.tzinfo is None:
        raise ValueError("Invalid retry state")
    delay = (
        min(settings.interval, 60 * 2 ** (failures - 1))
        if failures <= settings.max_retries
        else settings.interval
    )
    return now + timedelta(seconds=delay)


def next_midnight(now):
    if now.tzinfo is None:
        raise ValueError("Aware timestamp required")
    tomorrow = now.astimezone(ZoneInfo("Asia/Seoul")).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) + timedelta(days=1)
    return tomorrow.astimezone(UTC)
