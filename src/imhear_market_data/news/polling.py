"""Configured Korean news polling slots; calendar rules run locally with no HTTP I/O."""

import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

import holidays

DEFAULT_CONFIG = Path(__file__).with_name("polling.json")
KST = ZoneInfo("Asia/Seoul")


@lru_cache(maxsize=16)
def exchange_closures(year):
    if not 2000 <= year <= 2099:
        raise ValueError("KRX calendar year outside supported range")
    return frozenset(
        holidays.financial_holidays("XKRX", years=year, language="en_US", expand=False)
    )


@dataclass(frozen=True)
class Band:
    start_minute: int
    seconds: int
    name: str


@dataclass(frozen=True)
class Period:
    start: datetime
    end: datetime
    seconds: int
    name: str
    trading_day: bool


@dataclass(frozen=True)
class PollingPolicy:
    bands: tuple[Band, ...]
    closed_seconds: int
    extra_closed: frozenset[date]
    extra_open: frozenset[date]

    def is_trading_day(self, day):
        if day in self.extra_closed:
            return False
        if day in self.extra_open:
            return True
        return day.weekday() < 5 and day not in exchange_closures(day.year)

    def period_at(self, now):
        if now.tzinfo is None:
            raise ValueError("Timezone-aware news polling clock required")
        local = now.astimezone(KST)
        midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
        end = midnight + timedelta(days=1)
        if not self.is_trading_day(local.date()):
            return Period(midnight, end, self.closed_seconds, "closed", False)
        minute = local.hour * 60 + local.minute
        selected = self.bands[0]
        for band in self.bands[1:]:
            if band.start_minute > minute:
                end = midnight + timedelta(minutes=band.start_minute)
                break
            selected = band
        return Period(
            midnight + timedelta(minutes=selected.start_minute),
            end,
            selected.seconds,
            selected.name,
            True,
        )

    def interval_at(self, now):
        return self.period_at(now).seconds

    def next_run(self, now):
        period = self.period_at(now)
        ticks = math.floor((now - period.start).total_seconds() / period.seconds) + 1
        candidate = period.start + timedelta(seconds=ticks * period.seconds)
        return min(candidate, period.end).astimezone(UTC)


def read_policy(path=DEFAULT_CONFIG):
    try:
        path = Path(path)
        if path.stat().st_size > 65536:
            raise ValueError
        data = json.loads(path.read_text(encoding="utf-8"))
        expected = {
            "schemaVersion",
            "timeZone",
            "tradingDayBands",
            "closedDayIntervalSeconds",
            "extraClosedDates",
            "extraOpenDates",
        }
        if not isinstance(data, dict) or set(data) != expected:
            raise ValueError
        if type(data["schemaVersion"]) is not int or data["schemaVersion"] != 1:
            raise ValueError
        if data["timeZone"] != "Asia/Seoul":
            raise ValueError

        def seconds(value):
            if type(value) is not int or not 1 <= value <= 86400:
                raise ValueError
            return value

        rows = data["tradingDayBands"]
        if not isinstance(rows, list) or not 1 <= len(rows) <= 24:
            raise ValueError
        bands = []
        for row in rows:
            if not isinstance(row, dict) or set(row) != {"start", "intervalSeconds", "name"}:
                raise ValueError
            if not isinstance(row["start"], str) or not re.fullmatch(
                r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", row["start"]
            ):
                raise ValueError
            if not isinstance(row["name"], str) or not re.fullmatch(
                r"[a-z][a-z0-9-]{0,31}", row["name"]
            ):
                raise ValueError
            hour, minute = map(int, row["start"].split(":"))
            bands.append(Band(hour * 60 + minute, seconds(row["intervalSeconds"]), row["name"]))
        starts = [band.start_minute for band in bands]
        if starts[0] != 0 or starts != sorted(set(starts)):
            raise ValueError

        def dates(rows):
            if not isinstance(rows, list) or not all(isinstance(row, str) for row in rows):
                raise ValueError
            parsed = frozenset(date.fromisoformat(row) for row in rows)
            if len(parsed) != len(rows) or any(day.isoformat() not in rows for day in parsed):
                raise ValueError
            return parsed

        closed, opened = dates(data["extraClosedDates"]), dates(data["extraOpenDates"])
        if closed & opened:
            raise ValueError
        return PollingPolicy(
            tuple(bands), seconds(data["closedDayIntervalSeconds"]), closed, opened
        )
    except (ValueError, TypeError, KeyError, OSError, UnicodeError) as error:
        raise ValueError("Invalid news polling configuration") from error
