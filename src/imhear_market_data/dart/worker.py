"""Rescan stable daily windows; mutable result pages are never treated as durable cursors."""

from datetime import date, timedelta

from imhear_market_data.dart.client import DartError


def collect(client, store, start: date, end: date, *, corp_code="", max_pages=1000) -> dict:
    if start > end or (end - start).days > 365 or not 1 <= max_pages <= 10000:
        raise ValueError("Invalid DART date range or page limit")
    day, seen, changed, pages = start, 0, 0, 0
    while day <= end:
        number = 1
        while True:
            if pages >= max_pages:
                raise DartError("page-limit")
            result = client.page(day, number, corp_code)
            if result.total_pages and result.total_pages < number:
                raise DartError("invalid-page")
            changed += store.save_page(result.documents)
            seen += len(result.documents)
            pages += 1
            if number >= result.total_pages:
                break
            number += 1
        day += timedelta(days=1)
    store.complete(start, end, corp_code)
    return {"pages": pages, "observed": seen, "changed": changed}
