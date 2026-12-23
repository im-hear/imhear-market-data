"""Bounded reconciliation independent of ingestion, Kafka and notifications."""

import argparse
import json
import logging
import os
import time
from contextlib import ExitStack
from dataclasses import dataclass

from imhear_market_data.dart.client import DartClient
from imhear_market_data.documents.postgres import connect, lock_key

from .embedding import BATCH, VERSION, Embedder
from .index import index_one
from .source import CHUNK_VERSION
from .store import filing

FILINGS = """
SELECT d.receipt_no AS id FROM dart_disclosures d
LEFT JOIN rag_documents r ON r.document_id='dart:'||d.receipt_no
WHERE d.stock_code IS NOT NULL AND d.receipt_no > %s AND
(r.revision IS NULL OR r.revision<d.revision OR
(r.revision=d.revision AND NOT r.deleted AND r.chunk_version<%s))
ORDER BY d.receipt_no LIMIT %s"""
PENDING = """
SELECT d.document_id AS id FROM rag_documents d
WHERE NOT d.deleted AND d.document_id > %s AND EXISTS (
 SELECT 1 FROM rag_chunks c WHERE c.document_id=d.document_id
 AND NOT EXISTS (SELECT 1 FROM rag_vectors v
 WHERE v.document_id=c.document_id AND v.revision=c.revision
 AND v.chunk_version=c.chunk_version AND v.ordinal=c.ordinal AND v.model_version=%s))
ORDER BY d.document_id LIMIT %s"""


@dataclass
class Queue:
    sql: str
    version: str | int
    cursor: str = ""

    def run(self, db, limit, process):
        with db.transaction():
            rows = db.execute(self.sql, (self.cursor, self.version, limit)).fetchall()
        changed = failures = 0
        for row in rows:
            self.cursor = row["id"]
            try:
                changed += int(process(self.cursor))
            except Exception as exc:
                if db.closed:
                    raise
                failures += 1
                print(json.dumps({"id": self.cursor, "error": type(exc).__name__}), flush=True)
        # Failed rows stay eligible after wraparound, without blocking later IDs.
        if len(rows) < limit:
            self.cursor = ""
        return {"attempts": len(rows), "changed": changed, "failures": failures}


def cycle(db, model, dart, sources, vectors, limit, batch_size=BATCH):
    started = time.monotonic()
    stats = {}
    if dart:
        stats["filings"] = sources.run(db, limit, lambda n: filing(db, dart, n))
    stats["vectors"] = vectors.run(
        db, limit, lambda key: index_one(db, model, key, budget=480, batch_size=batch_size)
    )
    stats["elapsedMs"] = round(1000 * (time.monotonic() - started))
    print(json.dumps(stats), flush=True)
    return any(s["failures"] for s in stats.values() if isinstance(s, dict))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=int, default=300)
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--batch-size", type=int, choices=range(1, BATCH + 1), default=BATCH)
    parser.add_argument("--dart", action="store_true")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if not 30 <= args.interval <= 86400 or not 1 <= args.limit <= 100:
        parser.error("Expected 30..86400 seconds and 1..100 documents per queue")
    sources, vectors = Queue(FILINGS, CHUNK_VERSION), Queue(PENDING, VERSION)
    with ExitStack() as stack:
        db = stack.enter_context(connect())
        with db.transaction():
            if not db.execute(
                "SELECT pg_try_advisory_lock(%s) AS acquired", (lock_key("rag:scheduler"),)
            ).fetchone()["acquired"]:
                raise RuntimeError("Scheduler already active")
        model = Embedder()
        stack.callback(model.close)
        dart = DartClient(os.environ["DART_API_KEY"]) if args.dart else None
        if dart:
            stack.callback(dart.close)
        while True:
            model.check_model()
            failed = cycle(db, model, dart, sources, vectors, args.limit, args.batch_size)
            if args.once:
                return int(failed)
            time.sleep(args.interval)


if __name__ == "__main__":
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        raise SystemExit(main())
    except Exception as exc:
        raise SystemExit(f"Scheduler failed ({type(exc).__name__})") from None
