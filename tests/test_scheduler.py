from unittest.mock import MagicMock, Mock

from test_rag import rag_db as rag_db

from imhear_market_data.rag.scheduler import PENDING, Queue


def test_failure_does_not_starve_next_page_and_replays(capsys):
    db = MagicMock()
    db.closed = False
    db.execute.return_value.fetchall.side_effect = [
        [{"id": "a"}, {"id": "b"}],
        [{"id": "c"}],
        [{"id": "a"}],
        [],
    ]
    work = Mock(side_effect=[ValueError("secret"), 2, 3, 1])
    q = Queue(PENDING, "v")
    assert q.run(db, 2, work) == {"attempts": 2, "changed": 2, "failures": 1}
    assert q.cursor == "b"
    assert q.run(db, 2, work)["changed"] == 3
    assert db.execute.call_args.args[1] == ("b", "v", 2)
    assert q.cursor == ""
    assert q.run(db, 2, work)["changed"] == 1
    assert q.run(db, 2, work)["attempts"] == 0
    assert "secret" not in capsys.readouterr().out


def test_pg_pending_replay_and_revision(rag_db):
    from test_rag import sample

    from imhear_market_data.rag.embedding import DIM, VERSION
    from imhear_market_data.rag.index import index_one, migrate
    from imhear_market_data.rag.store import article

    migrate(rag_db)
    item = sample()
    article(rag_db, item)
    model = Mock()
    model.embed.side_effect = lambda texts: [[1.0] + [0.0] * (DIM - 1) for _ in texts]
    queue = Queue(PENDING, VERSION)

    def run():
        return queue.run(rag_db, 10, lambda key: index_one(rag_db, model, key))

    assert run()["changed"] > 0
    assert run()["attempts"] == 0
    article(rag_db, item.model_copy(update={"version": item.version + 1, "text": "변경"}))
    assert run()["changed"] == 1


def test_scheduler_batch_bounds():
    import pytest

    from imhear_market_data.rag.embedding import BATCH
    from imhear_market_data.rag.index import index_one

    for size in (0, BATCH + 1):
        with pytest.raises(ValueError, match="batch size"):
            index_one(None, None, "unreachable", batch_size=size)
