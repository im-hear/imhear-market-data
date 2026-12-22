"""Kiwoom 0B → KRX Tick. Business date is operator-supplied, never invented."""

import json
import re
from datetime import datetime

from imhear_market_data.kiwoom_rest import SEOUL
from imhear_market_data.settings import tick_source
from imhear_market_data.ticks import Tick


def unsigned_magnitude(value, *, maximum):
    if not isinstance(value, str) or not re.fullmatch(r"[+-]?[0-9]{1,15}", value):
        raise ValueError("Invalid signed magnitude")
    result = abs(int(value))
    if not 0 < result <= maximum:
        raise ValueError("Magnitude outside supported range")
    return result


def session_date(received_at, business_date):
    if received_at.tzinfo is None or received_at.astimezone(SEOUL).date() != business_date:
        raise ValueError("Business date mismatch; restart with a verified trading date")


def parse_frame(frame, dataset, received_at, business_date):
    if tick_source(dataset) != "kiwoom-ticks":
        raise ValueError("Kiwoom frame requires Kiwoom dataset")
    session_date(received_at, business_date)
    if not isinstance(frame, str) or len(frame.encode()) > 1024 * 1024:
        raise ValueError("Invalid or oversized Kiwoom frame")
    message = json.loads(frame)
    if not isinstance(message, dict) or message.get("trnm") != "REAL":
        raise ValueError("Expected REAL message")
    rows = message.get("data")
    if not isinstance(rows, list) or not 1 <= len(rows) <= 100:
        raise ValueError("Invalid trade batch")
    result = []
    for row in rows:
        if not isinstance(row, dict) or row.get("type") != "0B":
            raise ValueError("Expected stock execution event")
        values = row.get("values")
        if not isinstance(values, dict) or values.get("9081") != "KRX":
            raise ValueError("Expected explicit KRX exchange")
        clock = values.get("20")
        if not isinstance(clock, str) or not re.fullmatch(r"[0-9]{6}", clock):
            raise ValueError("Invalid execution time")
        when = datetime.combine(business_date, datetime.strptime(clock, "%H%M%S").time(), SEOUL)
        if when > received_at:
            raise ValueError("Execution time is in the future")
        cumulative = values.get("13")
        if not isinstance(cumulative, str) or not re.fullmatch(r"[0-9]{1,15}", cumulative):
            raise ValueError("Invalid cumulative volume")
        # Kiwoom 0B FID 10 can use one ASCII space in the sign position.
        price = values.get("10")
        if isinstance(price, str) and re.fullmatch(r" [0-9]{1,15}", price):
            price = price[1:]
        result.append(
            Tick(
                dataset=dataset,
                symbol=row.get("item"),
                event_time=when,
                received_at=received_at,
                price=unsigned_magnitude(price, maximum=999999999999),
                volume=unsigned_magnitude(values.get("15"), maximum=10**12),
                cumulative_volume=int(cumulative),
                raw_fields=(json.dumps(row, sort_keys=True, separators=(",", ":")),),
            )
        )
    return result
