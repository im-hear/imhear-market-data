"""Kiwoom unadjusted daily snapshots; provider aggregates, never execution events."""

import hashlib
import json
import re
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

from imhear_market_data.settings import live_dataset


def normalize(data):
    if (
        data.get("source") != "kiwoom-rest-daily"
        or data.get("environment") not in {"paper", "real"}
        or data.get("adjusted") is not False
        or not re.fullmatch(r"[0-9]{6}", data.get("symbol", ""))
    ):
        raise ValueError("Unsupported daily snapshot identity or adjustment")
    fetched = datetime.fromisoformat(data["fetchedAt"])
    if fetched.tzinfo is None:
        raise ValueError("Timezone required")
    start, end = date.fromisoformat(data["start"]), date.fromisoformat(data["end"])
    if not 0 <= (end - start).days <= 90:
        raise ValueError("Invalid daily range")
    rows = data["rows"]
    if not isinstance(rows, list) or len(rows) > 91:
        raise ValueError("Invalid daily rows")
    result, seen = [], set()
    for row in rows:
        if not re.fullmatch(r"[0-9]{8}", row["dt"]):
            raise ValueError("Invalid business date")
        day = datetime.strptime(row["dt"], "%Y%m%d").date()
        if not start <= day <= end or day > fetched.astimezone(ZoneInfo("Asia/Seoul")).date():
            raise ValueError("Daily row outside source range")
        if day in seen:
            raise ValueError("Duplicate daily row")
        seen.add(day)
        prices = {}
        for name, key in [
            ("open_price", "open_pric"),
            ("high_price", "high_pric"),
            ("low_price", "low_pric"),
            ("close_price", "cur_prc"),
        ]:
            value = row[key]
            if not isinstance(value, str) or not re.fullmatch(r"[+-]?[0-9]{1,12}", value):
                raise ValueError("Invalid daily price")
            prices[name] = abs(int(value))
            if prices[name] == 0:
                raise ValueError("Zero daily price")
        if not all(
            prices["low_price"] <= prices[k] <= prices["high_price"]
            for k in ("open_price", "close_price")
        ):
            raise ValueError("Invalid daily OHLC")
        if not isinstance(row["trde_qty"], str) or not re.fullmatch(
            r"[0-9]{1,15}", row["trde_qty"]
        ):
            raise ValueError("Invalid daily volume")
        result.append(
            dict(
                dataset=live_dataset("kiwoom", data["environment"]),
                symbol=data["symbol"],
                business_date=day,
                adjusted=False,
                **prices,
                volume=int(row["trde_qty"]),
                fetched_at=fetched.astimezone(UTC).replace(tzinfo=None),
                source=data["source"],
                status="provisional",
                raw_payload=row,
            )
        )
    return sorted(result, key=lambda bar: bar["business_date"])


def store(db, bars):
    """Atomic batch. Newer fetches may correct history; older captures never replace it."""
    counts = dict(inserted=0, updated=0, unchanged=0, stale=0)
    columns = (
        "dataset",
        "symbol",
        "business_date",
        "adjusted",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "volume",
        "fetched_at",
        "source",
        "status",
    )
    try:
        with db.cursor() as c:
            for bar in sorted(bars, key=lambda b: (b["dataset"], b["symbol"], b["business_date"])):
                raw = json.dumps(bar["raw_payload"], sort_keys=True, separators=(",", ":"))
                digest = hashlib.sha256(raw.encode()).hexdigest()
                values = tuple(bar[k] for k in columns) + (raw, digest)
                c.execute(
                    "INSERT INTO market_rest_daily_bars ("
                    + ",".join(columns)
                    + ",raw_payload,content_hash) VALUES ("
                    + ",".join(["%s"] * 14)
                    + ") "
                    "ON DUPLICATE KEY UPDATE symbol=market_rest_daily_bars.symbol",
                    values,
                )
                inserted = c.rowcount == 1
                key = values[:4]
                c.execute(
                    "SELECT fetched_at,content_hash FROM market_rest_daily_bars "
                    "WHERE dataset=%s AND symbol=%s AND business_date=%s AND adjusted=%s "
                    "FOR UPDATE",
                    key,
                )
                previous = c.fetchone()
                if inserted:
                    counts["inserted"] += 1
                elif previous["fetched_at"] > bar["fetched_at"]:
                    counts["stale"] += 1
                elif previous["fetched_at"] == bar["fetched_at"]:
                    if previous["content_hash"] != digest:
                        raise ValueError("Conflicting daily snapshot at same fetch time")
                    counts["unchanged"] += 1
                else:
                    c.execute(
                        "UPDATE market_rest_daily_bars SET "
                        + ",".join(k + "=%s" for k in columns[4:])
                        + ",raw_payload=%s,content_hash=%s WHERE dataset=%s AND symbol=%s "
                        "AND business_date=%s AND adjusted=%s",
                        values[4:] + key,
                    )
                    counts["updated"] += 1
        db.commit()
    except BaseException:
        db.rollback()
        raise
    return counts


def persist(data):
    from imhear_market_data.rest_snapshot import initialize
    from imhear_market_data.storage import connect

    bars = normalize(data)
    db = connect()
    try:
        initialize(db)
        return store(db, bars)
    finally:
        db.close()
