"""Index the latest persisted revision only. Never wait for inference under a DB lock."""

import json
from array import array
from pathlib import Path
from time import monotonic

from imhear_market_data.documents.postgres import migrate_schema

from .embedding import BATCH, VERSION
from .store import _lock


def migrate(db):
    migrate_schema(db, "rag", Path(__file__).with_name("vectors.sql"), version=2)


def _complete(db, identity, count):
    row = db.execute(
        """SELECT count(*) AS n FROM rag_vectors
      WHERE document_id=%s AND model_version=%s""",
        (identity, VERSION),
    ).fetchone()
    return row["n"] == count


def index_one(db, embedder, identity, *, force=False):
    with db.transaction():
        chunks = db.execute(
            """SELECT revision,chunk_version,ordinal,content FROM rag_chunks
            WHERE document_id=%s ORDER BY ordinal""",
            (identity,),
        ).fetchall()
        if not chunks or (not force and _complete(db, identity, len(chunks))):
            return 0
    version = (chunks[0]["revision"], chunks[0]["chunk_version"])
    vectors = []
    deadline = monotonic() + 480
    for start in range(0, len(chunks), BATCH):
        if monotonic() > deadline:
            raise TimeoutError("Embedding deadline exceeded")
        batch = chunks[start : start + BATCH]
        vectors.extend(array("f", v) for v in embedder.embed([c["content"] for c in batch]))

    with db.transaction():
        doc = _lock(db, identity)
        if (
            not doc
            or doc["deleted"]
            or (doc["revision"], doc["chunk_version"]) != version
            or (not force and _complete(db, identity, len(chunks)))
        ):
            return 0
        db.execute(
            "DELETE FROM rag_vectors WHERE document_id=%s AND model_version=%s", (identity, VERSION)
        )
        with db.cursor() as cur:
            cur.executemany(
                """INSERT INTO rag_vectors
                (document_id,revision,chunk_version,ordinal,model_version,embedding)
                VALUES (%s,%s,%s,%s,%s,%s::vector)""",
                (
                    (
                        identity,
                        *version,
                        c["ordinal"],
                        VERSION,
                        json.dumps(v.tolist(), allow_nan=False),
                    )
                    for c, v in zip(chunks, vectors, strict=True)
                ),
            )
    return len(chunks)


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
