from unittest.mock import Mock

from imhear_market_data.rag.batch import nearest, prepare
from imhear_market_data.rag.embedding import VERSION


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
    assert db.execute.call_args.args[1] == ("[1.0]", "005930", VERSION)
