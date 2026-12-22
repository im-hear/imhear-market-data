"""News event contract: article revisions and per-symbol search evidence."""

ARTICLE_FIELDS = (
    "schemaVersion",
    "documentId",
    "documentType",
    "source",
    "contentHash",
    "collectedAt",
    "title",
    "originalUrl",
    "providerUrl",
    "publishedAt",
)


def article_payload(snapshot, detected_by):
    return {**{key: snapshot[key] for key in ARTICLE_FIELDS}, "changeDetectedBy": detected_by}


def revision_event(article, snapshots, *, identity, revision, symbol):
    if not snapshots:
        raise ValueError("News association snapshot missing")
    latest = max(snapshots, key=lambda row: (row["collected_at"], row["query_hash"]))
    representative = latest["snapshot"]
    event = article_payload(article, article.get("changeDetectedBy"))
    event.update(
        eventId=f"naver-news:{identity}:{revision}:{symbol}",
        version=revision,
        symbol=symbol,
        association="configured-search-query",
        searchMatches=[
            {
                "searchQuery": row["search_query"],
                "summary": row["snapshot"]["summary"],
                "summaryType": row["snapshot"]["summaryType"],
                "collectedAt": row["snapshot"]["collectedAt"],
                "contentHash": row["snapshot"]["contentHash"],
            }
            for row in snapshots
        ],
        # These v1 aliases describe this symbol's latest search snapshot, not
        # the search that detected the article revision.
        searchQuery=latest["search_query"],
        summary=representative["summary"],
        summaryType=representative["summaryType"],
        raw=representative["raw"],
        searchSnapshotCollectedAt=representative["collectedAt"],
    )
    return event
