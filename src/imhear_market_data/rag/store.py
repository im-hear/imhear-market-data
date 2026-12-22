"""Serialize replacements per source document. One transaction includes the outbox."""

import hashlib
import json
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from imhear_market_data.documents.postgres import lock_key, migrate_schema

from .source import CHUNK_VERSION, Article, clean, extract, split

TOPIC = "imhear.rag.chunks.v1"


@dataclass(frozen=True)
class Document:
    identity: str
    revision: int
    source: str
    symbol: str | None
    url: str
    license: str
    published_date: date
    published_at: datetime | None
    collected_at: datetime


def migrate(db):
    migrate_schema(db, "rag", Path(__file__).with_name("chunks.sql"))


def _lock(db, identity):
    db.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("rag:" + identity),))
    return db.execute(
        "SELECT * FROM rag_documents WHERE document_id=%s FOR UPDATE", (identity,)
    ).fetchone()


def _notify(db, identity, revision):
    payload = json.dumps(
        dict(schemaVersion=1, documentId=identity, version=revision, chunkVersion=CHUNK_VERSION)
    )
    db.execute("INSERT INTO rag_outbox(partition_key,payload) VALUES (%s,%s)", (identity, payload))


def save(db, doc: Document, text: str) -> bool:
    fingerprint = hashlib.sha256(text.encode()).hexdigest()
    with db.transaction():
        old = _lock(db, doc.identity)
        if old:
            if old["revision"] > doc.revision or old["chunk_version"] > CHUNK_VERSION:
                return False
            if old["revision"] == doc.revision:
                if old["deleted"]:
                    return False
                if (
                    old["fingerprint"],
                    old["url"],
                    old["symbol"],
                    old["published_date"],
                    old["published_at"],
                    old["license"],
                ) != (
                    fingerprint,
                    doc.url,
                    doc.symbol,
                    doc.published_date,
                    doc.published_at,
                    doc.license,
                ):
                    raise ValueError("Document version collision")
                if old["chunk_version"] == CHUNK_VERSION:
                    return False
            db.execute("DELETE FROM rag_documents WHERE document_id=%s", (doc.identity,))
        db.execute(
            """INSERT INTO rag_documents
            (document_id,revision,source,symbol,url,license,published_date,published_at,
            collected_at,chunk_version,fingerprint) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (
                doc.identity,
                doc.revision,
                doc.source,
                doc.symbol,
                doc.url,
                doc.license,
                doc.published_date,
                doc.published_at,
                doc.collected_at,
                CHUNK_VERSION,
                fingerprint,
            ),
        )
        with db.cursor() as cur:
            cur.executemany(
                """INSERT INTO rag_chunks VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (
                    (doc.identity, doc.revision, CHUNK_VERSION, i, a, b, t)
                    for i, (a, b, t) in enumerate(split(text))
                ),
            )
        _notify(db, doc.identity, doc.revision)
        return True


def withdraw(db, identity, revision):
    with db.transaction():
        old = _lock(db, identity)
        if not old or old["revision"] != revision or old["deleted"]:
            return False
        db.execute("DELETE FROM rag_chunks WHERE document_id=%s", (identity,))
        db.execute("UPDATE rag_documents SET deleted=true WHERE document_id=%s", (identity,))
        _notify(db, identity, revision)
        return True


def article(db, item: Article):
    doc = Document(
        "wikinews:" + item.slug,
        item.version,
        "wikinews",
        item.symbol,
        str(item.url),
        item.license,
        item.published_date,
        item.published_at,
        item.collected_at,
    )
    return save(db, doc, clean(item.text))


def filing(db, client, receipt):
    identity = "dart:" + receipt
    with db.transaction():
        row = db.execute(
            """SELECT d.revision,d.stock_code,d.receipt_date,d.last_collected_at
            FROM dart_disclosures d LEFT JOIN rag_documents r ON r.document_id=%s
            WHERE d.receipt_no=%s AND (r.document_id IS NULL OR r.revision<d.revision
            OR (r.revision=d.revision AND NOT r.deleted AND r.chunk_version<%s))""",
            (identity, receipt, CHUNK_VERSION),
        ).fetchone()
    if not row:
        return False
    text = extract(client.original(receipt), receipt)
    doc = Document(
        identity,
        row["revision"],
        "opendart",
        row["stock_code"],
        "https://dart.fss.or.kr/dsaf001/main.do?rcpNo=" + receipt,
        "OpenDART",
        row["receipt_date"],
        None,
        row["last_collected_at"],
    )
    with db.transaction():
        latest = db.execute(
            "SELECT revision FROM dart_disclosures WHERE receipt_no=%s FOR SHARE", (receipt,)
        ).fetchone()
        if not latest or latest["revision"] != doc.revision:
            raise ValueError("Source changed during download")
        return save(db, doc, text)
