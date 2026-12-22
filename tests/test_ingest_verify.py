from unittest.mock import Mock

import pytest

from imhear_market_data.documents.verify import verify


@pytest.mark.parametrize("total,unique,ok", [(0, 0, False), (2, 1, False), (1, 1, True)])
def test_require_both_providers(total, unique, ok):
    db = Mock()
    db.execute.return_value.fetchall.return_value = [
        dict(provider="news", total=1, unique_ids=1, latest=None),
        dict(provider="dart", total=total, unique_ids=unique, latest=None),
    ]
    assert verify(db) is ok
