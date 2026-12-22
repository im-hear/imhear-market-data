"""Check ingestion without logging document text, credentials or provider payloads."""

from .postgres import connect


def verify(db):
    rows = db.execute("""
        SELECT 'dart' AS provider, count(*) AS total, count(DISTINCT receipt_no) AS unique_ids,
               max(last_collected_at) AS latest FROM dart_disclosures
        UNION ALL
        SELECT 'news', count(*), count(DISTINCT document_id), max(last_collected_at)
        FROM naver_news_documents
    """).fetchall()
    for row in rows:
        print(row["provider"], row["total"], row["unique_ids"], row["latest"])
    return len(rows) == 2 and all(row["total"] == row["unique_ids"] > 0 for row in rows)


if __name__ == "__main__":
    with connect() as db:
        if not verify(db):
            raise SystemExit("Missing or duplicate documents")
