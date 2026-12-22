"""Overlapping time-window scans, with explicit coverage when search pagination is capped."""

from imhear_market_data.news.client import NewsError, target


def collect(client, store, symbol, query, since, *, max_pages=10):
    target(symbol, query)
    if since.tzinfo is None or not 1 <= max_pages <= 10:
        raise ValueError("Timezone-aware since and a 1..10 page bound are required")
    seen, changed, events, newest, oldest = 0, 0, 0, None, None
    page_signatures = set()
    coverage = "capped"
    for index in range(max_pages):
        result = client.page(query, 1 + index * 100)
        docs = result.documents
        if docs:
            times = [doc.published_at for doc in docs]
            if times != sorted(times, reverse=True) or (oldest and times[0] > oldest):
                raise NewsError("unstable-order", retryable=True)
            signature = tuple(doc.identity for doc in docs)
            if signature in page_signatures:
                raise NewsError("repeated-page", retryable=True)
            page_signatures.add(signature)
            newest = newest or times[0]
            oldest = times[-1]
        saved = store.save_page([d for d in docs if d.published_at >= since], symbol, query)
        changed += saved["changed"]
        events += saved["events"]
        seen += len(docs)
        if oldest and oldest < since:
            coverage = "window"
            break
        if 1 + index * 100 + len(docs) > result.total:
            coverage = "available-results"
            break
        if len(docs) < 100:
            raise NewsError("short-page", retryable=True)
    store.complete(symbol, query, since, newest, coverage)
    return {
        "symbol": symbol,
        "observed": seen,
        "changed": changed,
        "events": events,
        "coverage": coverage,
    }
