"""Normalize provider REST aggregates without fabricating ticks or quote times."""

import hashlib
import json
import re
from datetime import UTC, datetime

from imhear_market_data.kiwoom_rest import SEOUL, symbol_code
from imhear_market_data.kiwoom_ticks import unsigned_magnitude
from imhear_market_data.settings import live_dataset


def money(value):
    return str(unsigned_magnitude(value, maximum=999999999999))


def normalize(environment, symbol, price_response, minute_pages, fetched_at):
    dataset = live_dataset("kiwoom", environment)
    symbol_code(symbol)
    if fetched_at.tzinfo is None:
        raise ValueError("Timezone required")
    if price_response.get("stk_cd") != symbol:
        raise ValueError("Source symbol mismatch")
    bars = minute_bars(symbol, minute_pages, fetched_at)
    if bars:
        latest_day = datetime.fromisoformat(bars[-1]["start"]).astimezone(SEOUL).date()
        bars = [
            bar
            for bar in bars
            if datetime.fromisoformat(bar["start"]).astimezone(SEOUL).date() == latest_day
        ]
    quote = {
        "schemaVersion": 1,
        "dataset": dataset,
        "symbol": symbol,
        "market": "KRX",
        "price": money(price_response.get("cur_prc")),
        "eventTime": None,
        "receivedAt": fetched_at.astimezone(UTC).isoformat(),
        "chartAsOf": bars[-1]["start"] if bars else None,
        "source": "kiwoom-rest-price",
        "eventId": hashlib.sha256(
            json.dumps([dataset, symbol, price_response], sort_keys=True).encode()
        ).hexdigest(),
        "rawResponse": price_response,
        "rawMinuteResponse": minute_pages,
    }
    return quote, bars


def minute_bars(symbol, minute_pages, fetched_at):
    symbol_code(symbol)
    if fetched_at.tzinfo is None:
        raise ValueError("Timezone required")
    bars, seen = [], {}
    for page in minute_pages:
        if page.get("stk_cd") != symbol:
            raise ValueError("Source symbol mismatch")
        rows = page.get("stk_min_pole_chart_qry")
        if not isinstance(rows, list):
            raise ValueError("Invalid minute rows")
        for row in rows:
            try:
                stamp = row["cntr_tm"]
                if not isinstance(stamp, str) or not re.fullmatch(r"[0-9]{14}", stamp):
                    raise ValueError("Invalid minute timestamp")
                start = datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=SEOUL)
            except (KeyError, TypeError, ValueError):
                raise ValueError("Invalid minute timestamp") from None
            if start.second or start > fetched_at:
                raise ValueError("Invalid source minute")
            if stamp in seen:
                if seen[stamp] != row:
                    raise ValueError("Conflicting minute rows")
                continue
            seen[stamp] = row
            values = {
                k: money(row.get(v))
                for k, v in {
                    "open": "open_pric",
                    "high": "high_pric",
                    "low": "low_pric",
                    "close": "cur_prc",
                }.items()
            }
            if not all(
                int(values["low"]) <= int(values[k]) <= int(values["high"])
                for k in ("open", "close")
            ):
                raise ValueError("Invalid source OHLC")
            volume = row.get("trde_qty")
            if not isinstance(volume, str) or not re.fullmatch(r"[0-9]{1,15}", volume):
                raise ValueError("Invalid source volume")
            bars.append(
                {
                    "start": start.astimezone(UTC).isoformat().replace("+00:00", "Z"),
                    "intervalSeconds": 60,
                    **values,
                    "volume": int(volume),
                    "version": int(
                        hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()[:15],
                        16,
                    )
                    + 1,
                    "source": "kiwoom-rest-minute",
                    "status": "provisional",
                    "coverage": "unknown",
                }
            )
    bars.sort(key=lambda bar: bar["start"])
    return bars
