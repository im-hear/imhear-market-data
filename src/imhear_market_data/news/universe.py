"""Selection from an observed market-cap order; never synthesizes missing companies."""

from datetime import datetime

from imhear_market_data.news.client import target


def select_top_companies(pages, allowed, *, limit=100):
    if not 1 <= limit <= 500:
        raise ValueError("Invalid company count")
    targets, evidence, seen = [], [], set()
    rank = 0
    for page in pages:
        if (
            not isinstance(page, dict)
            or page.get("stockListSortType") != "MARKET_VALUE"
            or page.get("stockListCategoryType") != "KOSPI"
            or not isinstance(page.get("stocks"), list)
        ):
            raise ValueError("Invalid market-cap source")
        for row in page["stocks"]:
            rank += 1
            if not isinstance(row, dict):
                raise ValueError("Invalid ranking row")
            symbol = row.get("itemCode")
            if symbol not in allowed or symbol in seen:
                continue
            query = allowed[symbol]
            target(symbol, query)
            cap = row.get("marketValue")
            as_of = row.get("localTradedAt")
            if (
                not isinstance(cap, str)
                or not cap.replace(",", "").isdigit()
                or not isinstance(as_of, str)
                or datetime.fromisoformat(as_of).tzinfo is None
            ):
                raise ValueError("Invalid market-cap source values")
            seen.add(symbol)
            targets.append({"symbol": symbol, "query": query})
            evidence.append(
                {
                    "symbol": symbol,
                    "query": query,
                    "sourceRank": rank,
                    "companyRank": len(targets),
                    "sourceName": row.get("stockName"),
                    "marketValueRaw": cap,
                    "marketValueDisplay": row.get("marketValueHangeul"),
                    "sourceAsOf": as_of,
                }
            )
            if len(targets) == limit:
                return targets, evidence
    raise ValueError("Insufficient ranked companies")
