"""Explicit Worker commands, separate from the HTTP application."""

import argparse
import asyncio
import json
import logging
import re
import signal
import time
from datetime import date, datetime
from pathlib import Path

import httpx
from dotenv import load_dotenv

from imhear_market_data.broker import Sender, consume_one, consumer, ensure_topics, topic
from imhear_market_data.collector import collect
from imhear_market_data.kiwoom_collector import collect as collect_kiwoom
from imhear_market_data.kiwoom_rest import KiwoomRest
from imhear_market_data.kiwoom_ticks import parse_frame as parse_kiwoom_frame
from imhear_market_data.rest import KisRest
from imhear_market_data.settings import environment, live_dataset, provider
from imhear_market_data.storage import connect, migrate
from imhear_market_data.ticks import parse_frame


def captured_ticks(path, expected_environment, expected_provider="kis"):
    with Path(path).open() as source:
        while line := source.readline(2 * 1024 * 1024):
            if len(line) >= 2 * 1024 * 1024:
                raise ValueError("Capture record exceeds limit")
            item = json.loads(line)
            if item.get("kind") in ("sessionStart", "connectionGap", "sessionEnd"):
                continue
            if item.get("kind") != "frame" or item.get("environment") != expected_environment:
                raise ValueError("Unknown capture record or environment mismatch")
            if item.get("provider", "kis") != expected_provider:
                raise ValueError("Capture provider mismatch")
            args = (
                item["frame"],
                live_dataset(expected_provider, expected_environment),
                datetime.fromisoformat(item["receivedAt"]),
            )
            if expected_provider == "kiwoom":
                yield from parse_kiwoom_frame(*args, date.fromisoformat(item["businessDate"]))
            else:
                yield from parse_frame(*args)


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--env-file", type=Path, help="Explicit local dotenv file")
    commands = result.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init")
    init.add_argument("--dataset", required=True)
    collect_parser = commands.add_parser("collect")
    collect_parser.add_argument("--symbols", nargs="+", required=True)
    collect_parser.add_argument("--capture", type=Path, required=True)
    collect_parser.add_argument("--max-trades", type=int, default=0)
    collect_parser.add_argument("--business-date", type=date.fromisoformat)
    worker = commands.add_parser("consume")
    worker.add_argument("--dataset", required=True)
    worker.add_argument("--group", required=True)
    worker.add_argument("--max-events", type=int, default=0)
    worker.add_argument("--max-seconds", type=float, default=0)
    replay = commands.add_parser("republish-capture")
    replay.add_argument("--capture", type=Path, required=True)
    history = commands.add_parser("daily")
    history.add_argument("--symbol", required=True)
    history.add_argument(
        "--start", type=lambda x: datetime.strptime(x, "%Y-%m-%d").date(), required=True
    )
    history.add_argument(
        "--end", type=lambda x: datetime.strptime(x, "%Y-%m-%d").date(), required=True
    )
    history.add_argument("--output", type=Path, required=True)
    history.add_argument("--store", action="store_true", help="Also persist Kiwoom daily bars")
    daily_import = commands.add_parser("daily-import")
    daily_import.add_argument("--input", type=Path, required=True)
    info = commands.add_parser("stock-info")
    info.add_argument("--symbol", required=True)
    info.add_argument("--output", type=Path, required=True)
    listing = commands.add_parser("stock-list")
    listing.add_argument("--market", choices=["0", "10"], required=True)
    listing.add_argument("--output", type=Path, required=True)
    listing.add_argument("--store", action="store_true")
    return result


def run(args):
    if args.env_file:
        if not args.env_file.is_file():
            raise ValueError("Specified env file does not exist")
        load_dotenv(args.env_file, override=False)
    if args.command == "init":
        topic(args.dataset)
        db = connect()
        try:
            migrate(db)
            ensure_topics(args.dataset)
        finally:
            db.close()
    elif args.command == "daily-import":
        from imhear_market_data.daily_storage import persist

        if args.input.stat().st_size > 32 * 1024 * 1024:
            raise ValueError("Daily snapshot exceeds size limit")
        print(json.dumps(persist(json.loads(args.input.read_text()))))
    elif args.command == "consume":
        if args.max_events < 0 or args.max_seconds < 0:
            raise ValueError("Limits must be nonnegative")
        db = connect()
        client = None
        try:
            client = consumer(args.dataset, args.group)
            started, count = time.monotonic(), 0
            while not args.max_events or count < args.max_events:
                if args.max_seconds and time.monotonic() - started >= args.max_seconds:
                    break
                metrics = consume_one(client, db, args.dataset)
                if metrics["input"]:
                    print(json.dumps(metrics), flush=True)
                    count += 1
        finally:
            if client is not None:
                client.close()
            db.close()
    else:
        env = environment()
        name = provider()
        if args.command == "collect":
            if (
                not 1 <= len(args.symbols) <= 10
                or len(set(args.symbols)) != len(args.symbols)
                or any(not re.fullmatch(r"[0-9]{6}", s) for s in args.symbols)
                or args.max_trades < 0
            ):
                raise ValueError("Choose 1-10 unique six-digit symbols and a nonnegative limit")
            if name == "kiwoom" and args.business_date is None:
                raise ValueError("Kiwoom collect requires --business-date")
            sender = Sender(topic(live_dataset(name, env)))
            # Refuse overwrites. A new file per process preserves interrupted sessions.
            with args.capture.open("x") as capture:
                if name == "kiwoom":
                    asyncio.run(
                        collect_kiwoom(
                            env,
                            args.symbols,
                            sender,
                            capture,
                            args.business_date,
                            max_trades=args.max_trades,
                        )
                    )
                else:
                    asyncio.run(collect(env, args.symbols, sender, capture, args.max_trades))
        elif args.command == "republish-capture":
            sender = Sender(topic(live_dataset(name, env)))
            for tick in captured_ticks(args.capture, env, name):
                sender.send(tick.symbol, tick.wire())
        else:
            if args.command == "stock-list" and name != "kiwoom":
                raise ValueError("stock-list requires MARKET_PROVIDER=kiwoom")

            if args.command == "daily" and args.store and name != "kiwoom":
                raise ValueError("daily --store requires MARKET_PROVIDER=kiwoom")

            async def query():
                async with httpx.AsyncClient() as client:
                    api = KiwoomRest(env, client) if name == "kiwoom" else KisRest(env, client)
                    if args.command == "stock-list":
                        return await api.stock_list(args.market)
                    if args.command == "daily":
                        return await api.daily(args.symbol, args.start, args.end)
                    return await api.stock_info(args.symbol)

            # Reserve path before external calls; never overwrite prior source snapshots.
            with args.output.open("x") as output:
                data = asyncio.run(query())
                output.write(json.dumps(data, ensure_ascii=False) + "\n")
            if args.command == "daily" and args.store:
                from imhear_market_data.daily_storage import persist

                print(json.dumps(persist(data)))
            if args.command == "stock-list" and args.store:
                from imhear_market_data.catalog_storage import persist

                print(json.dumps({"stored": persist([data])}))


def main():
    args = parser().parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    def stop(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        run(args)
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        # Validation/HTTP exceptions can contain raw input. Never print their body.
        logging.error("worker_failed command=%s error_type=%s", args.command, type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
