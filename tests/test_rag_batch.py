from unittest.mock import Mock

from test_rag import rag_db as rag_db
from test_rag import sample

from imhear_market_data.rag.batch import nearest, prepare
from imhear_market_data.rag.embedding import DIM, VERSION
from imhear_market_data.rag.index import backfill, migrate
from imhear_market_data.rag.source import CHUNK_VERSION
from imhear_market_data.rag.store import article


def test_batch_does_not_fetch_without_opt_in():
    db = Mock()
    prepare(db, None, 0)
    db.execute.assert_not_called()


def test_similarity_query_bound_to_symbol_and_version():
    from unittest.mock import MagicMock

    db, model = MagicMock(), Mock()
    model.embed.return_value = [[1.0]]
    db.execute.return_value.fetchone.return_value = None
    assert nearest(db, model, "005930", "태블릿") is None
    assert db.execute.call_args.args[1] == (
        "[1.0]",
        "005930",
        VERSION,
        CHUNK_VERSION,
        ["opendart", "wikinews", "policy"],
    )


def test_filing_check_rejects_same_symbol_news(rag_db):
    migrate(rag_db)
    item = sample()
    article(rag_db, item)
    model = Mock()
    model.embed.side_effect = lambda texts: [[1.0] + [0.0] * (DIM - 1) for _ in texts]
    assert backfill(rag_db, model) > 0
    assert backfill(rag_db, model) == 0
    assert nearest(rag_db, model, item.symbol, "공시", "opendart") is None
    hit = nearest(rag_db, model, item.symbol, "뉴스", "wikinews")
    assert hit["document_id"] == "wikinews:" + item.slug
