"""Daily KRX reference worker. No dependency on the streaming process."""

import argparse
import asyncio
import logging
from contextlib import closing
from datetime import date, datetime, time
from pathlib import Path

import httpx
import pymysql
from dotenv import load_dotenv

from imhear_market_data.alerts import set_reference
from imhear_market_data.core.krx import is_trading_day, previous_trading_day
from imhear_market_data.daily_storage import normalize
from imhear_market_data.kiwoom_rest import SEOUL, KiwoomRest, symbol_code
from imhear_market_data.settings import environment, live_dataset, provider
from imhear_market_data.storage import connect

LOG = logging.getLogger(__name__)


class MissingBar(Exception):
    """A delayed daily bar may become available on retry."""


async def register(api, symbol, day, prior, closed):
    dataset = live_dataset("kiwoom", api.environment)
    bars = normalize(await api.daily(symbol, prior, prior))
    if not bars:
        raise MissingBar
    (bar,) = bars
    if (
        bar["dataset"] != dataset
        or bar["symbol"] != symbol
        or bar["business_date"] != prior
        or not bar["volume"]
    ):
        raise ValueError("Unusable previous session")
    with closing(connect()) as db:
        set_reference(db, dataset, symbol, day, prior, bar["close_price"], extra_closed=closed)


async def collect(api, symbols, day, closed=frozenset()):
    if day in closed or not is_trading_day(day):
        LOG.info("day=%s status=closed", day)
        return True
    prior = previous_trading_day(day, extra_closed=closed)
    complete = True
    for symbol in dict.fromkeys(symbols):
        context = (day, prior, symbol_code(symbol))
        for attempt in range(1, 4):
            try:
                await register(api, symbol, day, prior, closed)
            except (MissingBar, httpx.TransportError, pymysql.err.OperationalError) as exc:
                reason = type(exc).__name__
                if attempt < 3:
                    LOG.warning(
                        "day=%s prior=%s symbol=%s status=retry attempt=%d reason=%s",
                        *context,
                        attempt,
                        reason,
                    )
                    await asyncio.sleep(2**attempt)
                    continue
            except (ValueError, KeyError, TypeError, RuntimeError, pymysql.MySQLError) as exc:
                # The REST adapter already retries transient HTTP failures.
                reason = type(exc).__name__
            else:
                LOG.info("day=%s prior=%s symbol=%s status=registered", *context)
                break
            complete = False
            LOG.error(
                "day=%s prior=%s symbol=%s status=failed attempt=%d reason=%s",
                *context,
                attempt,
                reason,
            )
            break
    return complete


async def run(args):
    closed = frozenset(args.extra_closed_date)
    last_run = None
    while True:
        now = datetime.now(SEOUL)
        day = now.date()
        if args.once or (now.time() >= args.at and day != last_run):
            async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
                api = KiwoomRest(environment(), client)
                ok = await collect(api, args.symbols, day, closed)
            if args.once:
                return 0 if ok else 1
            last_run = day
        await asyncio.sleep(30)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--symbols", nargs="+", type=symbol_code, required=True)
    parser.add_argument("--extra-closed-date", action="append", type=date.fromisoformat, default=[])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true")
    mode.add_argument("--at", type=time.fromisoformat, default=time(8, 30))
    args = parser.parse_args()
    if args.at.tzinfo is not None:
        parser.error("Use local KST time without offset")
    if args.env_file:
        if not args.env_file.is_file():
            parser.error("Missing env file")
        load_dotenv(args.env_file, override=False)
    if provider() != "kiwoom":
        parser.error("Set MARKET_PROVIDER=kiwoom")
    environment()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
