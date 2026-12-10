from datetime import datetime

from imhear_market_data.news.events import article_payload, revision_event


def test_event_keeps_article_revision_separate_from_old_search_evidence():
    article = {
        "schemaVersion": 1,
        "documentId": "naver-news:example",
        "documentType": "news-search-result",
        "source": "naver-api-hub",
        "contentHash": "new-hash",
        "collectedAt": "2026-12-10T05:02:00+00:00",
        "title": "Revised article",
        "originalUrl": "https://example.test/news",
        "providerUrl": "https://example.test/provider",
        "publishedAt": "2026-12-10T05:00:00+00:00",
        "searchQuery": "incorrect legacy query",
        "summary": "incorrect legacy snippet",
    }
    snapshot = {
        "summary": "Samsung-specific snippet",
        "summaryType": "provider-search-snippet",
        "collectedAt": "2026-12-10T05:01:00+00:00",
        "contentHash": "old-hash",
        "raw": {"description": "Samsung-specific snippet"},
    }
    event = revision_event(
        article,
        [
            {
                "search_query": "Samsung",
                "query_hash": "a" * 64,
                "collected_at": datetime(2026, 12, 10, 5, 1),
                "snapshot": snapshot,
            }
        ],
        identity="example",
        revision=2,
        symbol="005930",
    )
    assert event["schemaVersion"] == 1
    assert event["eventId"] == "naver-news:example:2:005930"
    assert event["title"] == "Revised article"
    assert event["contentHash"] == "new-hash"
    assert event["collectedAt"] == "2026-12-10T05:02:00+00:00"
    assert event["searchQuery"] == "Samsung"
    assert event["summary"] == "Samsung-specific snippet"
    assert event["searchMatches"][0]["contentHash"] == "old-hash"
    assert event["searchSnapshotCollectedAt"] == "2026-12-10T05:01:00+00:00"
    assert event["changeDetectedBy"] is None
    assert article["searchQuery"] == "incorrect legacy query"
    assert "searchQuery" not in article_payload(article, None)


def test_equal_time_query_alias_is_deterministic_and_keeps_all_matches():
    from test_news import doc

    article = doc().payload()
    snapshots = [
        {
            "search_query": query,
            "query_hash": key * 64,
            "collected_at": datetime(2026, 12, 10),
            "snapshot": {**article, "summary": snippet},
        }
        for query, key, snippet in [
            ("Samsung", "a", "Company snippet"),
            ("chips", "b", "Chip snippet"),
        ]
    ]
    event = revision_event(
        article,
        snapshots,
        identity="example",
        revision=1,
        symbol="005930",
    )
    reversed_event = revision_event(
        article,
        snapshots[::-1],
        identity="example",
        revision=1,
        symbol="005930",
    )
    assert event["searchQuery"] == reversed_event["searchQuery"] == "chips"
    assert event["summary"] == reversed_event["summary"] == "Chip snippet"
    assert {row["searchQuery"] for row in event["searchMatches"]} == {"Samsung", "chips"}
