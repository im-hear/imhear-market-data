"""Dedicated PostgreSQL connections, schema versions and ordered outbox delivery."""

import hashlib
import os
from pathlib import Path

import psycopg
from psycopg import IsolationLevel
from psycopg.rows import dict_row

DOMAINS = {"dart", "news", "rag"}
OUTBOXES = {"dart_outbox", "naver_news_outbox", "rag_outbox"}


def lock_key(name: str) -> int:
    return int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], signed=True)


def connect():
    password = os.getenv("DOCUMENT_PG_PASSWORD", "")
    if not password:
        raise ValueError("Document PostgreSQL password is required")
    try:
        port = int(os.getenv("DOCUMENT_PG_PORT", "15432"))
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        raise ValueError("Invalid document PostgreSQL port") from None
    sslmode = os.getenv("DOCUMENT_PG_SSLMODE", "prefer")
    if sslmode not in {"disable", "prefer", "require", "verify-ca", "verify-full"}:
        raise ValueError("Invalid document PostgreSQL SSL mode")
    connection = psycopg.connect(
        host=os.getenv("DOCUMENT_PG_HOST", "127.0.0.1"),
        port=port,
        dbname=os.getenv("DOCUMENT_PG_DATABASE", "imhear_documents"),
        user=os.getenv("DOCUMENT_PG_USER", "imhear_documents"),
        password=password,
        sslmode=sslmode,
        connect_timeout=10,
        application_name="imhear-documents",
        options="-c timezone=UTC -c statement_timeout=15000 -c lock_timeout=10000",
        row_factory=dict_row,
        autocommit=False,
    )
    connection.isolation_level = IsolationLevel.READ_COMMITTED
    return connection


def migrate_schema(db, domain: str, path: Path, version: int = 1):
    if (
        domain not in DOMAINS
        or isinstance(version, bool)
        or not isinstance(version, int)
        or version < 1
    ):
        raise ValueError("Invalid document schema domain or version")
    script = path.read_text(encoding="utf-8")
    checksum = hashlib.sha256(script.encode()).hexdigest()
    try:
        with db.cursor() as cur:
            # Table rewrites receive a finite DDL budget, restored on commit/rollback.
            cur.execute("SET LOCAL statement_timeout='10min'")
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("documents:schema"),))
            cur.execute(
                "CREATE TABLE IF NOT EXISTS document_schema ("
                "domain TEXT NOT NULL, version INTEGER NOT NULL, checksum CHAR(64) NOT NULL,"
                "PRIMARY KEY(domain,version))"
            )
            cur.execute(
                "SELECT checksum FROM document_schema WHERE domain=%s AND version=%s",
                (domain, version),
            )
            previous = cur.fetchone()
            if previous and previous["checksum"] != checksum:
                raise ValueError("Applied document PostgreSQL schema checksum differs")
            if not previous:
                for statement in script.split(";"):
                    if statement.strip():
                        cur.execute(statement)
                cur.execute(
                    "INSERT INTO document_schema VALUES (%s,%s,%s)", (domain, version, checksum)
                )
        db.commit()
    except BaseException:
        db.rollback()
        raise


def publish_outbox(db, sender, table: str, lock_name: str, batch_size=100):
    if table not in OUTBOXES or not 1 <= batch_size <= 1000:
        raise ValueError("Invalid document outbox or batch size")
    key = lock_key("documents:" + lock_name)
    with db.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s) AS acquired", (key,))
        if not cur.fetchone()["acquired"]:
            db.rollback()
            return 0
    try:
        with db.cursor() as cur:
            cur.execute(
                f"SELECT id,partition_key,payload FROM {table} "
                "WHERE published_at IS NULL ORDER BY id LIMIT %s",
                (batch_size,),
            )
            rows = cur.fetchall()
        # A session lock preserves publication order without holding a DB
        # transaction or source-write locks across network delivery.
        db.commit()
        for row in rows:
            sender.send(row["partition_key"], row["payload"].encode())
        with db.cursor() as cur:
            for row in rows:
                cur.execute(
                    f"UPDATE {table} SET published_at=clock_timestamp() WHERE id=%s",
                    (row["id"],),
                )
        db.commit()
        return len(rows)
    except BaseException:
        db.rollback()
        raise
    finally:
        if not db.closed and not db.broken:
            with db.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (key,))
            db.commit()
