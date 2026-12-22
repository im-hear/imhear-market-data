import json
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from test_rag import rag_db as rag_db
from test_rag import sample

from imhear_market_data.rag.embedding import DIGEST, DIM, MODEL, Embedder, validate
from imhear_market_data.rag.index import backfill, index_one, migrate
from imhear_market_data.rag.store import TOPIC, article, withdraw
from imhear_market_data.rag.worker import handle

UNIT = [1.0] + [0.0] * (DIM - 1)


def test_local_embedding():
    def respond(request):
        assert request.url.host == "127.0.0.1"
        if request.url.path == "/api/tags":
            return httpx.Response(200, json={"models": [dict(name=MODEL, digest=DIGEST)]})
        assert json.loads(request.content) == dict(model=MODEL, input=["공시"], truncate=False)
        return httpx.Response(200, json=dict(model=MODEL, embeddings=[UNIT]))

    with closing(Embedder(httpx.MockTransport(respond))) as client:
        assert client.embed(["공시"]) == [UNIT]


def test_digest_change():
    with closing(
        Embedder(httpx.MockTransport(lambda r: httpx.Response(200, json={"models": []})))
    ) as client:
        with pytest.raises(ValueError):
            client.embed(["x"])


@pytest.mark.parametrize(
    "bad", [[], [UNIT, UNIT], [[1]], [[0] * DIM], [[float("nan")] * DIM], [[True] * DIM]]
)
def test_invalid_vectors(bad):
    with pytest.raises(ValueError):
        validate(bad, 1)


def message(item):
    identity = "wikinews:" + item.slug
    msg = Mock()
    msg.error.return_value = None
    msg.key.return_value = identity.encode()
    msg.topic.return_value = TOPIC
    msg.value.return_value = json.dumps(
        dict(schemaVersion=1, documentId=identity, version=item.version, chunkVersion=1)
    )
    return msg


def test_bad_key_never_committed():
    msg = message(sample())
    msg.key.return_value = b"wrong"
    consumer = Mock()
    with pytest.raises(ValueError):
        handle(None, None, consumer, msg)
    consumer.commit.assert_not_called()


def test_replay_after_failure(rag_db):
    db = rag_db
    migrate(db)
    item = sample(text="가" * 13000)
    article(db, item)
    consumer = Mock()
    consumer.commit.return_value = [SimpleNamespace(error=None)]
    msg = message(item)
    client = Mock()
    client.embed.side_effect = [[UNIT] * 16, TimeoutError()]
    with pytest.raises(TimeoutError):
        handle(db, client, consumer, msg)
    consumer.commit.assert_not_called()
    with db.transaction():
        assert not db.execute("SELECT * FROM rag_search").fetchall()
    client.embed.side_effect = lambda texts: [UNIT] * len(texts)
    assert handle(db, client, consumer, msg) == 17
    assert len(client.embed.call_args.args[0]) == 1
    consumer.commit.assert_called_once_with(message=msg, asynchronous=False)
    assert handle(db, client, consumer, msg) == 0
    assert backfill(db, client) == 0
    assert backfill(db, client, force=True) == 17
    assert article(db, sample(version=2))
    with db.transaction():
        assert not db.execute("SELECT * FROM rag_search").fetchall()
    assert handle(db, client, consumer, msg) == 1
    with db.transaction():
        assert db.execute("SELECT revision FROM rag_search").fetchall() == [{"revision": 2}]
    withdraw(db, "wikinews:" + item.slug, 2)
    assert handle(db, client, consumer, msg) == 0
    assert not db.execute("SELECT * FROM rag_vectors").fetchall()


def test_update_during_inference(rag_db):
    db = rag_db
    migrate(db)
    item = sample()
    article(db, item)

    def change(texts):
        article(db, sample(version=2, text="수정"))
        return [UNIT]

    client = Mock()
    client.embed.side_effect = change
    assert index_one(db, client, "wikinews:" + item.slug) == 0
    assert not db.execute("SELECT * FROM rag_vectors").fetchall()
