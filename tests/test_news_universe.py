import pytest

from imhear_market_data.news.universe import select_top_companies


def page(rows):
    return {"stockListSortType": "MARKET_VALUE", "stockListCategoryType": "KOSPI", "stocks": rows}


def stock(code, name="Company", cap="100"):
    return {
        "itemCode": code,
        "stockName": name,
        "marketValue": cap,
        "marketValueHangeul": "display",
        "localTradedAt": "2026-12-10T17:00:00+09:00",
    }


def test_ranked_companies_filter_other_products_and_preserve_query_and_code():
    allowed = {"005930": "Samsung", "000660": "SK", "035420": "NAVER"}
    targets, evidence = select_top_companies(
        [
            page([stock("005930"), stock("005935"), stock("000660")]),
            page([stock("000660"), stock("035420")]),
        ],
        allowed,
        limit=3,
    )
    assert targets == [
        {"symbol": "005930", "query": "Samsung"},
        {"symbol": "000660", "query": "SK"},
        {"symbol": "035420", "query": "NAVER"},
    ]
    assert [r["sourceRank"] for r in evidence] == [1, 3, 5]
    assert len({r["symbol"] for r in evidence}) == 3
    assert evidence[0]["marketValueRaw"] == "100"


@pytest.mark.parametrize(
    "bad",
    [
        {"stockListSortType": "PRICE", "stockListCategoryType": "KOSPI", "stocks": []},
        {"stockListSortType": "MARKET_VALUE", "stockListCategoryType": "KOSDAQ", "stocks": []},
        page([stock("005930", cap="invalid")]),
        page([{**stock("005930"), "localTradedAt": "unknown"}]),
    ],
)
def test_bad_source_is_not_replaced_with_invented_ranking(bad):
    with pytest.raises(ValueError):
        select_top_companies([bad], {"005930": "Samsung"}, limit=1)


def test_insufficient_companies_are_reported_instead_of_silently_using_smaller_list():
    with pytest.raises(ValueError, match="Insufficient"):
        select_top_companies([page([stock("005930")])], {"005930": "Samsung"}, limit=2)
