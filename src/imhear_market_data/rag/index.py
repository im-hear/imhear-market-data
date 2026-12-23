"""Index the latest persisted revision only. Never wait for inference under a DB lock."""

import json
from pathlib import Path
from time import monotonic

from imhear_market_data.documents.postgres import migrate_schema

from .embedding import BATCH, VERSION
from .store import _lock


def migrate(db):
    migrate_schema(db, "rag", Path(__file__).with_name("vectors.sql"), version=2)
    migrate_schema(db, "rag", Path(__file__).with_name("stage.sql"), version=3)


def _complete(db, identity, count):
    row = db.execute(
        """SELECT count(*) AS n FROM rag_vectors
      WHERE document_id=%s AND model_version=%s""",
        (identity, VERSION),
    ).fetchone()
    return row["n"] == count


def _current(db, identity, version):
    doc = _lock(db, identity)
    return doc and not doc["deleted"] and (doc["revision"], doc["chunk_version"]) == version


def index_one(db, embedder, identity, *, force=False, budget=None, batch_size=BATCH):
    if not 1 <= batch_size <= BATCH:
        raise ValueError("Invalid embedding batch size")
    with db.transaction():
        doc = _lock(db, identity)
        if not doc or doc["deleted"]:
            return 0
        version = (doc["revision"], doc["chunk_version"])
        count = db.execute(
            "SELECT count(*) AS n FROM rag_chunks WHERE document_id=%s", (identity,)
        ).fetchone()["n"]
        if not count:
            raise ValueError("Missing live chunks")
        if not force and _complete(db, identity, count):
            return 0
    start = monotonic()
    while True:
        with db.transaction():
            batch = db.execute(
                """SELECT c.ordinal,c.content FROM rag_chunks c
                WHERE c.document_id=%s AND c.revision=%s AND c.chunk_version=%s
                AND NOT EXISTS (SELECT 1 FROM rag_vector_stage s WHERE
                s.document_id=c.document_id AND s.revision=c.revision
                AND s.chunk_version=c.chunk_version AND s.ordinal=c.ordinal
                AND s.model_version=%s)
                ORDER BY c.ordinal LIMIT %s""",
                (identity, *version, VERSION, batch_size),
            ).fetchall()
        if not batch:
            break
        if budget is not None and monotonic() - start > budget:
            raise TimeoutError("Resume staged batches on replay")
        vectors = embedder.embed([c["content"] for c in batch])
        with db.transaction():
            if not _current(db, identity, version):
                return 0
            if not force and _complete(db, identity, count):
                return 0
            with db.cursor() as cur:
                cur.executemany(
                    """INSERT INTO rag_vector_stage
                    (document_id,revision,chunk_version,ordinal,model_version,embedding)
                    VALUES (%s,%s,%s,%s,%s,%s::vector) ON CONFLICT DO NOTHING""",
                    (
                        (identity, *version, c["ordinal"], VERSION, json.dumps(v, allow_nan=False))
                        for c, v in zip(batch, vectors, strict=True)
                    ),
                )

    with db.transaction():
        if not _current(db, identity, version) or (not force and _complete(db, identity, count)):
            return 0
        db.execute(
            "DELETE FROM rag_vectors WHERE document_id=%s AND model_version=%s", (identity, VERSION)
        )
        inserted = db.execute(
            """WITH ready AS (
            DELETE FROM rag_vector_stage WHERE document_id=%s AND model_version=%s
            RETURNING document_id,revision,chunk_version,ordinal,model_version,embedding)
            INSERT INTO rag_vectors
            (document_id,revision,chunk_version,ordinal,model_version,embedding)
            SELECT * FROM ready""",
            (identity, VERSION),
        ).rowcount
        if inserted != count:
            raise ValueError("Incomplete vector set")
    return count


def backfill(db, embedder, *, force=False):
    last = ""
    total = 0
    while True:
        with db.transaction():
            docs = db.execute(
                """SELECT document_id FROM rag_documents
                WHERE NOT deleted AND document_id>%s ORDER BY document_id LIMIT 100""",
                (last,),
            ).fetchall()
        if not docs:
            return total
        for doc in docs:
            last = doc["document_id"]
            total += index_one(db, embedder, last, force=force)
