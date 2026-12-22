"""Recover missing Kiwoom minutes independently of the live quote stream."""

import argparse
import asyncio
import json
import logging
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pymysql
from dotenv import load_dotenv

from imhear_market_data.core.krx import is_trading_day, previous_trading_day
from imhear_market_data.kiwoom_rest import SEOUL, KiwoomRest, symbol_code
from imhear_market_data.kiwoom_snapshot import minute_bars
from imhear_market_data.rest_snapshot import initialize
from imhear_market_data.settings import environment, live_dataset, provider
from imhear_market_data.storage import connect

LOG = logging.getLogger(__name__)


def completed(symbol, pages, start, now, closed):
    cutoff = now.replace(second=0, microsecond=0)
    sessions = {}
    rows = []
    for bar in minute_bars(symbol, pages, now):
        stamp = datetime.fromisoformat(bar["start"])
        day = stamp.astimezone(SEOUL).date()
        if day < start or stamp >= cutoff:
            continue
        if day not in sessions:
            if day in closed or not is_trading_day(day):
                raise ValueError("Minute on closed session")
            sessions[day] = previous_trading_day(day, extra_closed=closed).isoformat()
        bar["previousTradingDay"] = sessions[day]
        rows.append((stamp.replace(tzinfo=None), bar))
    return rows


def restore(db, dataset, symbol, rows):
    # Both minute keys are UTC DATETIME. Never update a quote, tick or prior observation.
    try:
        with db.cursor() as cur:
            bounds = (dataset, symbol, rows[0][0], rows[-1][0])
            cur.execute(
                "SELECT minute FROM processing_bars WHERE dataset=%s AND symbol=%s "
                "AND minute BETWEEN %s AND %s UNION ALL "
                "SELECT minute FROM market_rest_bars WHERE dataset=%s AND symbol=%s "
                "AND minute BETWEEN %s AND %s",
                bounds + bounds,
            )
            seen = {row["minute"] for row in cur.fetchall()}
            missing = [
                (dataset, symbol, minute, json.dumps(bar))
                for minute, bar in rows
                if minute not in seen
            ]
            if missing:
                cur.executemany(
                    "INSERT INTO market_rest_bars (dataset,symbol,minute,payload) "
                    "VALUES (%s,%s,%s,%s)",
                    missing,
                )
        db.commit()
        return len(missing)
    except BaseException:
        db.rollback()
        raise


async def backfill(api, symbols, now, closed):
    day = now.astimezone(SEOUL).date()
    start = day - timedelta(days=7)
    dataset = live_dataset("kiwoom", api.environment)
    failures = 0
    for symbol in dict.fromkeys(symbols):
        try:
            pages = await api.minutes(symbol, day, since=start)
            rows = completed(symbol, pages, start, datetime.now(UTC), closed)
            if not rows:
                raise ValueError("No historical minutes")
            with closing(connect()) as db:
                for attempt in range(2):
                    try:
                        count = restore(db, dataset, symbol, rows)
                        break
                    except pymysql.IntegrityError as exc:
                        if attempt or exc.args[0] != 1062:
                            raise
            LOG.info(
                "symbol=%s pages=%d observed=%d inserted=%d first=%s last=%s",
                symbol,
                len(pages),
                len(rows),
                count,
                rows[0][1]["start"],
                rows[-1][1]["start"],
            )
        except (
            ValueError,
            KeyError,
            TypeError,
            RuntimeError,
            pymysql.MySQLError,
            httpx.HTTPError,
        ) as exc:
            failures += 1
            LOG.error("symbol=%s status=failed reason=%s", symbol, type(exc).__name__)
    return failures


async def run(args):
    async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
        api = KiwoomRest(environment(), client)
        return await backfill(
            api, args.symbols, datetime.now(SEOUL), frozenset(args.extra_closed_date)
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env-file", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--init", action="store_true")
    mode.add_argument("--symbols", nargs="+", type=symbol_code)
    parser.add_argument("--extra-closed-date", action="append", type=date.fromisoformat, default=[])
    args = parser.parse_args()
    if args.env_file:
        if not args.env_file.is_file():
            parser.error("Missing env file")
        load_dotenv(args.env_file, override=False)
    if args.init:
        with closing(connect()) as db:
            initialize(db)
        return 0
    if provider() != "kiwoom" or len(args.symbols) > 10:
        parser.error("Use MARKET_PROVIDER=kiwoom and at most ten symbols")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return int(bool(asyncio.run(run(args))))


if __name__ == "__main__":
    raise SystemExit(main())
