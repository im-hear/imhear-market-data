"""Read-only provider snapshots, separate from WebSocket execution projections."""

import argparse
import asyncio
import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from dotenv import load_dotenv

from imhear_market_data.kiwoom_rest import SEOUL, KiwoomRest
from imhear_market_data.kiwoom_snapshot import normalize as normalize_kiwoom
from imhear_market_data.rest import KisRest
from imhear_market_data.settings import environment, provider
from imhear_market_data.storage import connect


def money(value):
    if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,11}", value):
        raise ValueError("Invalid source price")
    return value


def minute_query_time(now: datetime) -> str:
    """Avoid KIS expanding a future query time with repeated current prices."""
    if now.tzinfo is None:
        raise ValueError("Timezone required")
    local_time = now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M00")
    return min(local_time, "153000")


def normalize(env, symbol, price_response, minute_response, fetched_at):
    if env not in {"paper", "real"} or not re.fullmatch(r"[0-9]{6}", symbol):
        raise ValueError("Invalid market identity")
    if fetched_at.tzinfo is None:
        raise ValueError("Timezone required")
    output = price_response["output"]
    if output.get("stck_shrn_iscd") != symbol:
        raise ValueError("Source symbol mismatch")
    rows = minute_response["output2"]
    if not isinstance(rows, list) or len(rows) > 30:
        raise ValueError("Unexpected minute response")
    bars = []
    seen = set()
    for row in rows:
        start = datetime.strptime(row["stck_bsop_date"] + row["stck_cntg_hour"], "%Y%m%d%H%M%S")
        start = start.replace(tzinfo=ZoneInfo("Asia/Seoul")).astimezone(UTC)
        if start.second or start in seen or start > fetched_at:
            raise ValueError("Invalid source minute")
        seen.add(start)
        values = {
            k: money(row[v])
            for k, v in {
                "open": "stck_oprc",
                "high": "stck_hgpr",
                "low": "stck_lwpr",
                "close": "stck_prpr",
            }.items()
        }
        if not all(
            int(values["low"]) <= int(values[k]) <= int(values["high"]) for k in ("open", "close")
        ):
            raise ValueError("Invalid source OHLC")
        if not re.fullmatch(r"[0-9]{1,15}", row["cntg_vol"]):
            raise ValueError("Invalid source volume")
        version = (
            int(hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()[:15], 16) + 1
        )
        bars.append(
            {
                "start": start.isoformat().replace("+00:00", "Z"),
                "intervalSeconds": 60,
                **values,
                "volume": int(row["cntg_vol"]),
                "version": version,
                "source": "kis-rest-minute",
                "status": "provisional",
                "coverage": "unknown",
            }
        )
    bars.sort(key=lambda bar: bar["start"])
    quote = {
        "schemaVersion": 1,
        "dataset": f"live-{env}",
        "symbol": symbol,
        "market": "KRX",
        "price": money(output["stck_prpr"]),
        "eventTime": None,
        "receivedAt": fetched_at.astimezone(UTC).isoformat(),
        "chartAsOf": bars[-1]["start"] if bars else None,
        "source": "kis-rest-price",
        "eventId": hashlib.sha256(json.dumps(output, sort_keys=True).encode()).hexdigest(),
        "rawResponse": price_response,
        "rawMinuteResponse": minute_response,
    }
    return quote, bars


def initialize(db):
    with db.cursor() as c:
        c.execute("SELECT GET_LOCK('rest_snapshot_migration',10) AS acquired")
        if c.fetchone()["acquired"] != 1:
            raise RuntimeError("Migration lock unavailable")
        try:
            c.execute(
                "CREATE TABLE IF NOT EXISTS rest_snapshot_migrations "
                "(version INT PRIMARY KEY, checksum CHAR(64) NOT NULL)"
            )
            for version, filename in [(1, "001_rest_snapshot.sql"), (2, "002_rest_daily.sql")]:
                sql = (Path(__file__).parent / "migrations" / filename).read_text(encoding="utf-8")
                checksum = hashlib.sha256(sql.encode()).hexdigest()
                c.execute(
                    "SELECT checksum FROM rest_snapshot_migrations WHERE version=%s", (version,)
                )
                row = c.fetchone()
                if row and row["checksum"] != checksum:
                    raise ValueError("Applied REST migration changed")
                if not row:
                    for statement in sql.split(";"):
                        if statement.strip():
                            c.execute(statement)
                    c.execute(
                        "INSERT INTO rest_snapshot_migrations VALUES (%s,%s)", (version, checksum)
                    )
            db.commit()
        finally:
            c.execute("SELECT RELEASE_LOCK('rest_snapshot_migration')")
            db.commit()


def store(db, quote, bars):
    # REST candles are provider aggregates, never fabricated execution events.
    try:
        with db.cursor() as c:
            c.execute(
                "INSERT INTO market_rest_quotes VALUES (%s,%s,%s) "
                "ON DUPLICATE KEY UPDATE payload=VALUES(payload)",
                (quote["dataset"], quote["symbol"], json.dumps(quote)),
            )
            for bar in bars:
                minute = datetime.fromisoformat(bar["start"]).replace(tzinfo=None)
                c.execute(
                    "INSERT INTO market_rest_bars VALUES (%s,%s,%s,%s) "
                    "ON DUPLICATE KEY UPDATE payload=VALUES(payload)",
                    (quote["dataset"], quote["symbol"], minute, json.dumps(bar)),
                )
        db.commit()
    except BaseException:
        db.rollback()
        raise


async def fetch_snapshot(api, env, symbol, name):
    if name == "kiwoom":
        day = datetime.now(UTC).astimezone(SEOUL).date()
        price = await api.price(symbol)
        minutes = await api.minutes(symbol, day)
        fetched_at = datetime.now(UTC)
        if fetched_at.astimezone(SEOUL).date() != day:
            raise ValueError("Snapshot crossed business date; retry in a new run")
        return normalize_kiwoom(env, symbol, price, minutes, fetched_at)
    if name != "kis":
        raise ValueError("Unknown provider")
    price = await api._query(
        "/uapi/domestic-stock/v1/quotations/inquire-price",
        "FHKST01010100",
        {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol},
    )
    minutes = await api._query(
        "/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",
        "FHKST03010200",
        {
            "FID_COND_MRKT_DIV_CODE": "J",
            "FID_INPUT_ISCD": symbol,
            "FID_INPUT_HOUR_1": minute_query_time(datetime.now(UTC)),
            "FID_PW_DATA_INCU_YN": "Y",
            "FID_ETC_CLS_CODE": "",
        },
    )
    return normalize(env, symbol, price, minutes, datetime.now(UTC))


async def run(args):
    load_dotenv(args.env_file, override=False)
    env = environment()
    name = provider()
    db = connect()
    try:
        initialize(db)
        async with httpx.AsyncClient() as client:
            api = KiwoomRest(env, client) if name == "kiwoom" else KisRest(env, client)
            while True:
                for symbol in args.symbols:
                    quote, bars = await fetch_snapshot(api, env, symbol, name)
                    store(db, quote, bars)
                    print(
                        json.dumps(
                            {
                                "symbol": symbol,
                                "dataset": quote["dataset"],
                                "bars": len(bars),
                                "source": quote["source"],
                            }
                        ),
                        flush=True,
                    )
                if args.once:
                    break
                await asyncio.sleep(args.interval_seconds)
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--interval-seconds", type=int, default=120)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if (
        not 1 <= len(args.symbols) <= 10
        or any(not re.fullmatch(r"[0-9]{6}", s) for s in args.symbols)
        or args.interval_seconds < 60
    ):
        parser.error("Choose 1-10 symbols and an interval of at least 60 seconds")
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        print(
            json.dumps(
                {"errorType": type(error).__name__, "message": "REST snapshot worker stopped"}
            ),
            flush=True,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
