"""Persist Kiwoom KOSPI and KOSDAQ listings for paged search."""

import re

from imhear_market_data.storage import connect


def persist(listings):
    rows = []
    for listing in listings:
        market = {"0": "코스피", "10": "코스닥"}[listing["market"]]
        for page in listing["pages"]:
            for item in page["list"]:
                symbol, name = item.get("code"), item.get("name")
                if (
                    isinstance(symbol, str)
                    and re.fullmatch(r"[A-Z0-9]{6}", symbol)
                    and isinstance(name, str)
                    and name.strip()
                ):
                    rows.append((symbol, name.strip(), market))
    if not rows:
        raise ValueError("Empty stock catalog")
    db = connect()
    try:
        with db.cursor() as cur:
            cur.execute("""CREATE TABLE IF NOT EXISTS market_stock_catalog (
                symbol CHAR(6) PRIMARY KEY, name VARCHAR(160) NOT NULL,
                market VARCHAR(8) NOT NULL, updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_catalog_name (name)) CHARACTER SET utf8mb4""")
            cur.executemany(
                """INSERT INTO market_stock_catalog (symbol,name,market) VALUES (%s,%s,%s)
                ON DUPLICATE KEY UPDATE name=VALUES(name),market=VALUES(market),
                updated_at=CURRENT_TIMESTAMP""",
                rows,
            )
        db.commit()
        return len(rows)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
