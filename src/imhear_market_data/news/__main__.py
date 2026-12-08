"""Independent NAVER API HUB news collector and outbox publisher."""

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dotenv import load_dotenv
from pymysql import InterfaceError, OperationalError

from imhear_market_data.news.client import NewsClient, NewsError, target
from imhear_market_data.news.storage import TOPIC, NewsStore, migrate
from imhear_market_data.news.worker import collect
from imhear_market_data.storage import connect


def read_targets(path):
    if path.stat().st_size > 100_000:
        raise ValueError("Targets file too large")
    rows = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list) or not 1 <= len(rows) <= 100:
        raise ValueError("Provide 1..100 news targets")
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
    publisher = sub.add_parser("publish")
    publisher.add_argument("--once", action="store_true")
    publisher.add_argument("--interval", type=float, default=5)
    publisher.add_argument("--create-topic", action="store_true")
    args = parser.parse_args(argv)
    if args.env_file:
        if not args.env_file.is_file():
            parser.error("Environment file does not exist")
        load_dotenv(args.env_file, override=False)
    try:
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
        failures = 0
        while True:
            db, client = None, None
            try:
                db = connect()
                store = NewsStore(db)
                if args.command == "init":
                    migrate(db)
                    print('{"schema":"naver-news","ready":true}')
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
                        print(json.dumps(result), flush=True)
                else:
                    print(json.dumps({"published": store.publish(sender)}), flush=True)
                failures = 0
            except NewsError as exc:
                if not exc.retryable or args.once:
                    raise
                failures += 1
                print(
                    json.dumps({"status": "retrying", "code": exc.code}),
                    file=sys.stderr,
                    flush=True,
                )
            except (InterfaceError, OperationalError, RuntimeError):
                if getattr(args, "once", True):
                    raise
                failures += 1
                print(
                    '{"status":"retrying","code":"storage-or-delivery"}',
                    file=sys.stderr,
                    flush=True,
                )
            finally:
                if client is not None:
                    client.close()
                if db is not None:
                    db.close()
            if args.once:
                return 0
            time.sleep(min(300, 2 ** min(failures, 8)) if failures else args.interval)
    except KeyboardInterrupt:
        return 0
    except Exception as exc:
        code = exc.code if isinstance(exc, NewsError) else type(exc).__name__
        print(json.dumps({"status": "failed", "code": code}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
