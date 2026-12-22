"""Manual ingestion and replay. Source and embedding workers run independently."""

import argparse
import logging
import os
from pathlib import Path

from imhear_market_data.broker import Sender
from imhear_market_data.dart.client import DartClient
from imhear_market_data.documents.postgres import connect, publish_outbox

from .source import CHUNK_VERSION, Article
from .store import TOPIC, article, filing, migrate, withdraw


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(required=True, dest="job")
    commands.add_parser("init")
    commands.add_parser("news").add_argument("file", type=Path)
    commands.add_parser("publish")
    commands.add_parser("dart").add_argument("--limit", type=int, default=100)
    remove = commands.add_parser("withdraw")
    remove.add_argument("identity")
    remove.add_argument("revision", type=int)
    args = parser.parse_args()
    with connect() as db:
        if args.job == "init":
            migrate(db)
        elif args.job == "news":
            with args.file.open("rb") as stream:
                while line := stream.readline(10_000_001):
                    if len(line) > 10_000_000:
                        raise ValueError("Oversized article")
                    article(db, Article.model_validate_json(line))
        elif args.job == "withdraw":
            if not withdraw(db, args.identity, args.revision):
                raise ValueError("No matching live document")
        elif args.job == "publish":
            print("published", publish_outbox(db, Sender(TOPIC), "rag_outbox", "rag:publish"))
        else:
            if not 1 <= args.limit <= 1000:
                parser.error("limit must be 1..1000")
            with db.transaction():
                rows = db.execute(
                    """SELECT d.receipt_no FROM dart_disclosures d
                  LEFT JOIN rag_documents r ON r.document_id='dart:'||d.receipt_no
                  WHERE r.document_id IS NULL OR r.revision<d.revision OR
                  (r.revision=d.revision AND NOT r.deleted AND r.chunk_version<%s)
                  ORDER BY d.receipt_no LIMIT %s""",
                    (CHUNK_VERSION, args.limit),
                ).fetchall()
            client = DartClient(os.environ.get("DART_API_KEY", ""))
            try:
                for row in rows:
                    filing(db, client, row["receipt_no"])
            finally:
                client.close()


if __name__ == "__main__":
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        main()
    except Exception as exc:
        raise SystemExit(f"RAG preparation failed ({type(exc).__name__})") from None
