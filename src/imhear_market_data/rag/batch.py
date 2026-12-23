"""Index approved documents and verify retrieval without a running Kafka consumer."""

import argparse
import logging
import os
from contextlib import closing
from pathlib import Path

from imhear_market_data.dart.client import DartClient
from imhear_market_data.documents.postgres import connect

from .embedding import VERSION, Embedder
from .index import backfill
from .source import CHUNK_VERSION, Article
from .store import article, filing


def prepare(db, news, limit):
    if news:
        with news.open("rb") as stream:
            while line := stream.readline(10_000_001):
                if len(line) > 10_000_000:
                    raise ValueError("Oversized article")
                article(db, Article.model_validate_json(line))
    if limit:
        with db.transaction():
            rows = db.execute(
                """SELECT d.receipt_no FROM dart_disclosures d LEFT JOIN rag_documents r
                   ON r.document_id='dart:'||d.receipt_no
                   WHERE d.stock_code IS NOT NULL AND (r.revision IS NULL OR
                   r.revision<d.revision OR (r.revision=d.revision AND NOT r.deleted
                   AND r.chunk_version<%s)) ORDER BY d.receipt_date DESC, d.receipt_no DESC
                   LIMIT %s""",
                (CHUNK_VERSION, limit),
            ).fetchall()
        with closing(DartClient(os.environ["DART_API_KEY"])) as client:
            for row in rows:
                filing(db, client, row["receipt_no"])


def nearest(db, model, symbol, query, source=None):
    vector = str(model.embed([query])[0])
    with db.transaction():
        return db.execute(
            """SELECT d.document_id, v.embedding <=> %s::vector AS distance
            FROM rag_documents d JOIN rag_vectors v USING(document_id, revision, chunk_version)
            WHERE NOT d.deleted AND d.symbol=%s AND v.model_version=%s
              AND d.chunk_version=%s AND d.source=ANY(%s)
            ORDER BY distance, d.document_id, v.ordinal LIMIT 1""",
            (
                vector,
                symbol,
                VERSION,
                CHUNK_VERSION,
                [source] if source else ["opendart", "wikinews", "policy"],
            ),
        ).fetchone()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--news", type=Path)
    parser.add_argument("--dart-limit", type=int, default=0)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--query", required=True)
    parser.add_argument("--verify-source", choices=["opendart", "wikinews", "policy"])
    args = parser.parse_args()
    if not 0 <= args.dart_limit <= 100 or not 1 <= len(args.query.strip()) <= 500:
        parser.error("Invalid batch limit or query")
    with connect() as db, closing(Embedder()) as model:
        model.check_model()
        prepare(db, args.news, args.dart_limit)
        print("indexed", backfill(db, model))
        source = args.verify_source
        if not source and bool(args.dart_limit) != bool(args.news):
            source = "opendart" if args.dart_limit else "wikinews"
        hit = nearest(db, model, args.symbol, args.query, source)
        if not hit:
            raise SystemExit("No matching indexed documents")
        print("nearest", hit["document_id"], "distance", round(hit["distance"], 4))


if __name__ == "__main__":
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        main()
    except Exception as exc:
        raise SystemExit(f"Batch failed ({type(exc).__name__})") from None
