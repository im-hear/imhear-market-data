"""Check ingestion without logging document text, credentials or provider payloads."""

import argparse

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


def preflight(db):
    row = db.execute("""
        SELECT current_user = 'document_collector'
           AND current_database() = 'imhear_documents'
           AND has_table_privilege('dart_disclosures', 'INSERT')
           AND has_table_privilege('naver_news_documents', 'INSERT')
           AND NOT has_table_privilege('rag_vectors', 'SELECT')
           AND EXISTS (SELECT FROM pg_extension WHERE extname = 'vector') AS ready
    """).fetchone()
    return row["ready"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--preflight", action="store_true")
    args = parser.parse_args()
    with connect() as db:
        if args.preflight:
            if not preflight(db):
                raise SystemExit("Check database, pgvector and collector grants")
            print("Collector database ready")
        elif not verify(db):
            raise SystemExit("Missing or duplicate documents")
