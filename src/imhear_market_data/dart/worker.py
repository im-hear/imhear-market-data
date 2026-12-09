"""Rescan stable daily windows; mutable result pages are never treated as durable cursors."""

import hashlib
from datetime import date, timedelta

from imhear_market_data.dart.client import DartError


def collect(
    client,
    store,
    start: date,
    end: date,
    *,
    corp_code="",
    max_pages=1000,
    targets: frozenset[str] | None = None,
) -> dict:
    if start > end or (end - start).days > 365 or not 1 <= max_pages <= 10000:
        raise ValueError("Invalid DART date range or page limit")
    if targets is not None and not targets:
        raise ValueError("DART target set must not be empty")
    day, seen, selected, changed, pages = start, 0, 0, 0, 0
    while day <= end:
        number = 1
        while True:
            if pages >= max_pages:
                raise DartError("page-limit")
            result = client.page(day, number, corp_code, corp_cls="Y")
            if result.total_pages and result.total_pages < number:
                raise DartError("invalid-page")
            documents = result.documents
            if targets is not None:
                documents = [d for d in documents if d.item.stock_code in targets]
            if documents:
                changed += store.save_page(documents)
            selected += len(documents)
            seen += len(result.documents)
            pages += 1
            if number >= result.total_pages:
                break
            number += 1
        day += timedelta(days=1)
    result = {"pages": pages, "observed": seen, "selected": selected, "changed": changed}
    if targets is not None:
        # A newly added company must not inherit an older universe's scan record.
        identity = f"Y|{corp_code}|{'|'.join(sorted(targets))}"
        scope = "kospi:" + hashlib.sha256(identity.encode()).hexdigest()
        store.complete(start, end, corp_code, scope=scope)
        result["targetCount"] = len(targets)
    else:
        # Full KOSPI scans must not reuse an all-market or selected-company checkpoint.
        store.complete(start, end, corp_code, scope=f"kospi:all:{corp_code or 'all'}")
        result["targetCount"] = None
    return result
