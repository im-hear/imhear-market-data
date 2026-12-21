"""Local KRX calendar shared by market processing and news scheduling."""

from datetime import date, timedelta
from functools import lru_cache

import holidays


@lru_cache(maxsize=16)
def exchange_closures(year: int) -> frozenset[date]:
    if not 2000 <= year <= 2099:
        raise ValueError("KRX calendar year outside supported range")
    closures = frozenset(
        holidays.financial_holidays("XKRX", years=year, language="en_US", expand=False)
    )
    if not closures:
        raise ValueError("KRX closure calendar unavailable")
    return closures


def is_trading_day(day: date) -> bool:
    return day.weekday() < 5 and day not in exchange_closures(day.year)


def previous_trading_day(day: date, *, extra_closed: frozenset[date] = frozenset()) -> date:
    """Require an open business day and skip only confirmed closures."""
    if day in extra_closed or not is_trading_day(day):
        raise ValueError("Business date is not a KRX trading day")
    prior = day - timedelta(days=1)
    while prior in extra_closed or not is_trading_day(prior):
        prior -= timedelta(days=1)
    return prior
