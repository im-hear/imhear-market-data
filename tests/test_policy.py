from datetime import UTC, datetime
from unittest.mock import Mock

import httpx
import pytest
from test_rag import rag_db as rag_db

from imhear_market_data.rag.batch import nearest
from imhear_market_data.rag.embedding import DIM
from imhear_market_data.rag.index import backfill, migrate
from imhear_market_data.rag.policy import DETAIL, fetch, matching, parse, persist

N = "148000111"
NOW = datetime(2026, 12, 22, tzinfo=UTC)
HTML = f"""
<meta property="og:url" content="{DETAIL}{N}">
<meta property="article:published_time" content="2026-12-21T17:00:00Z">
<div class="view_cont"><p>삼성전자는 신제품 출시</p><div><p>제외</p></div></div>
<!-- S: kogl --><img src="/images/v5/common/open_type_01.png">
텍스트에 한하여 공공누리 제1유형(출처표시)<!--// E: kogl -->"""


def test_publication_and_permissions():
    with httpx.Client(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, text=HTML, headers={"Content-Type": "text/html"})
        )
    ) as c:
        page = fetch(c, DETAIL + N)
    assert parse(page, N, NOW, 7)[1] == "삼성전자는 신제품 출시"
    assert parse(page.replace("01.png", "02.png"), N, NOW, 7) is None
    assert parse(page.replace("제1유형", "제2유형"), N, NOW, 7) is None
    assert parse(page.replace("12-21", "12-01"), N, NOW, 7) is None
    with pytest.raises(ValueError):
        parse(page, "148123456", NOW, 7)
    targets = [{"query": "삼성전자", "symbol": "005930"}]
    assert list(matching("삼성전자우", targets)) == []
    assert list(matching("삼성전자는", targets)) == ["005930"]


def test_policy_to_pgvector(rag_db):
    migrate(rag_db)
    published, body = parse(HTML, N, NOW, 7)
    assert persist(rag_db, N, "005930", published, NOW, body)
    assert not persist(rag_db, N, "005930", published, NOW, body)
    model = Mock()
    model.embed.return_value = [[1.0] + [0.0] * (DIM - 1)]
    assert backfill(rag_db, model) == 1
    assert (
        nearest(rag_db, model, "005930", "신제품", "policy")["document_id"] == f"policy:{N}:005930"
    )
    assert nearest(rag_db, model, "000660", "신제품", "policy") is None
