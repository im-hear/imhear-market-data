"""Explicit worker entry points; importing the web app starts no workers."""

import argparse
import asyncio
import json
import logging
import re
import signal
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

from imhear_market_data.broker import Sender, consume_loop, consumer, ensure_topics, topics
from imhear_market_data.collector import collect
from imhear_market_data.replay import replay, synthetic
from imhear_market_data.storage import connect, migrate, publish_outbox


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, help="Explicit untracked local configuration")
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init")
    init.add_argument("--dataset", required=True)
    capture = commands.add_parser("collect")
    capture.add_argument("--environment", choices=["paper", "real"], default="paper")
    capture.add_argument("--symbols", nargs="+", default=["005930"])
    capture.add_argument("--capture", type=Path, required=True)
    capture.add_argument("--max-trades", type=int, default=0)
    fixture = commands.add_parser("fixture")
    fixture.add_argument("--count", type=int, default=1000)
    fixture.add_argument("--output", type=Path, required=True)
    replay_parser = commands.add_parser("replay")
    replay_parser.add_argument("--dataset", required=True)
    replay_parser.add_argument("--input", type=Path, required=True)
    replay_parser.add_argument(
        "--rate", type=float, default=0, help="Source trades/second; 0 unlimited"
    )
    replay_parser.add_argument("--reverse-window", type=int, default=1)
    replay_parser.add_argument("--duplicate-every", type=int, default=0)
    worker = commands.add_parser("consume")
    worker.add_argument("--dataset", required=True)
    worker.add_argument("--group", required=True)
    worker.add_argument("--batch-size", type=int, default=1)
    worker.add_argument("--wait", type=float, default=0.1)
    worker.add_argument("--max-batches", type=int, default=0)
    worker.add_argument("--metrics", type=Path, required=True)
    worker.add_argument(
        "--failpoint", choices=["before-db-commit", "after-db-commit", "after-offset-commit"]
    )
    outbox = commands.add_parser("outbox")
    outbox.add_argument("--dataset", required=True)
    outbox.add_argument("--once", action="store_true")
    outbox.add_argument("--failpoint", choices=["after-outbox-send"])
    args = parser.parse_args()
    if args.command == "consume":
        if not 1 <= args.batch_size <= 1000 or not 0.01 <= args.wait <= 5 or args.max_batches < 0:
            parser.error("batch-size 1..1000, wait 0.01..5, max-batches >= 0 required")
    if args.command == "replay":
        if (
            not args.dataset.startswith("replay-")
            or not 1 <= args.reverse_window <= 1000
            or not 0 <= args.rate <= 100000
            or args.duplicate_every < 0
        ):
            parser.error("Invalid replay dataset, rate, window or duplicate interval")
    if args.command == "fixture" and not 1 <= args.count <= 1000000:
        parser.error("count must be 1..1000000")
    if args.command == "collect":
        if (
            not 1 <= len(set(args.symbols)) <= 10
            or args.max_trades < 0
            or any(not re.fullmatch(r"[0-9]{6}", symbol) for symbol in args.symbols)
        ):
            parser.error("Use 1..10 unique six-digit symbols and max-trades >= 0")
    if getattr(args, "failpoint", None) and not args.dataset.startswith("replay-"):
        parser.error("Crash injection is limited to replay datasets")
    return args


def run(args):
    if args.env_file:
        load_dotenv(args.env_file, override=False)
    if args.command == "fixture":
        with args.output.open("x") as output:
            for trade in synthetic(args.count, "replay-fixture"):
                output.write(trade.wire().decode() + "\n")
        return
    if args.command == "collect":
        sender = Sender(topics(f"live-{args.environment}")[0])
        with args.capture.open("a") as output:
            asyncio.run(collect(args.environment, args.symbols, sender, output, args.max_trades))
        return
    topics(args.dataset)
    if args.command == "replay":
        sender = Sender(topics(args.dataset)[0])
        with args.input.open() as source:
            count = replay(
                source, sender, args.dataset, args.rate, args.reverse_window, args.duplicate_every
            )
        print(json.dumps({"replayedSourceTrades": count}))
        return
    connection = connect()
    try:
        if args.command == "init":
            migrate(connection)
            ensure_topics(args.dataset)
        elif args.command == "consume":
            client = consumer(args.dataset, args.group)
            with args.metrics.open("a") as output:
                consume_loop(
                    client,
                    connection,
                    args.dataset,
                    args.batch_size,
                    args.wait,
                    args.max_batches,
                    args.failpoint,
                    output,
                )
        elif args.command == "outbox":
            sender = Sender(topics(args.dataset)[1])
            while True:
                sent = publish_outbox(connection, sender.send, args.dataset, args.failpoint)
                if not sent:
                    if args.once:
                        break
                    time.sleep(0.5)
    finally:
        connection.close()


def main():
    args = arguments()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    def terminate(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminate)
    try:
        run(args)
    except KeyboardInterrupt:
        return
    except Exception as exc:
        # Exception payloads can contain upstream responses or DB connection details.
        logging.error(
            "worker_failed type=%s command=%s; inspect input and service status",
            type(exc).__name__,
            args.command,
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
