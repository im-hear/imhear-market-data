"""Independent NAVER API HUB news collector and outbox publisher."""

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dotenv import load_dotenv

from imhear_market_data.core.document_worker import RunContext
from imhear_market_data.documents.postgres import connect
from imhear_market_data.news.client import NewsClient, NewsError, target
from imhear_market_data.news.postgres import TOPIC, NewsStore, migrate
from imhear_market_data.news.watch import run_watch
from imhear_market_data.news.worker import collect


def read_targets(path):
    if path.stat().st_size > 100_000:
        raise ValueError("Targets file too large")
    rows = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list) or not 1 <= len(rows) <= 2000:
        raise ValueError("Provide 1..2000 news targets")
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"symbol", "query"}:
            raise ValueError("Each target requires symbol and query")
        target(row["symbol"], row["query"])
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    scan = sub.add_parser("collect")
    scan.add_argument("--targets", type=Path, required=True)
    scan.add_argument("--lookback-hours", type=int, default=48)
    scan.add_argument("--max-pages", type=int, default=10)
    scan.add_argument("--daily-budget", type=int, default=1000)
    scan.add_argument("--interval", type=float, default=300)
    scan.add_argument("--once", action="store_true")
    scan.add_argument("--max-retries", type=int, default=3)
    watch = sub.add_parser("watch")
    watch.add_argument(
        "--targets", type=Path, default=Path(__file__).with_name("kospi-top100.json")
    )
    watch.add_argument("--lookback-hours", type=int, default=2)
    watch.add_argument("--max-pages", type=int, default=10)
    watch.add_argument("--daily-budget", type=int, default=20000)
    timing = watch.add_mutually_exclusive_group()
    timing.add_argument("--interval", type=float, help="Explicit fixed interval override")
    timing.add_argument("--schedule", type=Path, help="Time-band/holiday JSON configuration")
    watch.add_argument("--once", action="store_true")
    watch.add_argument("--max-retries", type=int, default=3)
    watch.add_argument("--reset-errors", action="store_true")
    publisher = sub.add_parser("publish")
    publisher.add_argument("--once", action="store_true")
    publisher.add_argument("--interval", type=float, default=5)
    publisher.add_argument("--create-topic", action="store_true")
    publisher.add_argument("--max-retries", type=int, default=3)
    args = parser.parse_args(argv)
    if args.env_file:
        if not args.env_file.is_file():
            parser.error("Environment file does not exist")
        load_dotenv(args.env_file, override=False)
    run = RunContext("news", args.command, NewsError)
    try:
        retries = getattr(args, "max_retries", 0)
        if not 0 <= retries <= 10:
            raise ValueError("Retry count must be 0..10")
        run.max_retries = 0 if getattr(args, "once", True) else retries
        if args.command == "watch":
            return run_watch(args, read_targets(args.targets), run)
        if hasattr(args, "interval") and not 1 <= args.interval <= 86400:
            raise ValueError("Polling interval must be 1..86400 seconds")
        if args.command == "collect":
            targets = read_targets(args.targets)
            if not 1 <= args.lookback_hours <= 24 * 21 or not 1 <= args.max_pages <= 10:
                raise ValueError("Invalid news time window or page bound")
            if not 1 <= args.daily_budget <= 25000:
                raise ValueError("Invalid daily request budget")
            client_id = os.environ.get("NAVER_NEWS_CLIENT_ID", "")
            secret = os.environ.get("NAVER_NEWS_CLIENT_SECRET", "")
            # Validate credentials before entering the restart loop.
            validation = NewsClient(client_id, secret)
            validation.close()
        if args.command == "publish":
            from imhear_market_data.broker import Sender, broker_config

            if args.create_topic:
                from confluent_kafka import KafkaError, KafkaException
                from confluent_kafka.admin import AdminClient, NewTopic

                admin = AdminClient(broker_config())
                futures = admin.create_topics(
                    [NewTopic(TOPIC, num_partitions=3, replication_factor=1)], request_timeout=20
                )
                for future in futures.values():
                    try:
                        future.result()
                    except KafkaException as exc:
                        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                            raise
            sender = Sender(TOPIC)
        while True:
            db, client = None, None
            run.begin("connect")
            delay = args.interval if hasattr(args, "interval") else 0
            try:
                db = connect()
                store = NewsStore(db)
                run.stage = args.command
                if args.command == "init":
                    migrate(db)
                    run.success(schema="naver-news", ready=True)
                    return 0
                if args.command == "collect":
                    client = NewsClient(
                        client_id,
                        secret,
                        reserve=lambda store=store: store.reserve_request(
                            client_id, args.daily_budget
                        ),
                    )
                    since = datetime.now(UTC) - timedelta(hours=args.lookback_hours)
                    for row in targets:
                        result = collect(
                            client,
                            store,
                            row["symbol"],
                            row["query"],
                            since,
                            max_pages=args.max_pages,
                        )
                        run.emit("completed", **result)
                    run.success(targets=len(targets))
                else:
                    run.success(published=store.publish(sender))
            except Exception as exc:
                delay = run.retry(exc)
                if delay is None:
                    raise
            finally:
                if client is not None:
                    client.close()
                if db is not None:
                    db.close()
            if args.once:
                return 0
            time.sleep(delay)
    except KeyboardInterrupt:
        run.emit("stopped")
        return 130 if args.command == "watch" and args.once else 0
    except Exception as exc:
        run.failed(exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
