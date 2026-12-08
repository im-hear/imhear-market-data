"""Independent OpenDART collector and transactional-outbox publisher."""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from pymysql import InterfaceError, OperationalError

from imhear_market_data.dart.client import DartClient, DartError
from imhear_market_data.dart.storage import TOPIC, DartStore, migrate
from imhear_market_data.dart.worker import collect
from imhear_market_data.storage import connect


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    sub.add_parser("sync-corporations")
    scan = sub.add_parser("collect")
    scan.add_argument("--start", type=lambda v: datetime.strptime(v, "%Y-%m-%d").date())
    scan.add_argument("--end", type=lambda v: datetime.strptime(v, "%Y-%m-%d").date())
    scan.add_argument("--corp-code", default="")
    scan.add_argument("--lookback-days", type=int, default=2)
    scan.add_argument("--max-pages", type=int, default=1000)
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
    client = None
    try:
        if args.command in {"collect", "sync-corporations"}:
            client = DartClient(os.environ.get("DART_API_KEY", ""))
        if args.command == "collect":
            if (args.start is None) != (args.end is None) or not 0 <= args.lookback_days <= 30:
                raise ValueError("Provide both start/end or a 0..30 day lookback")
            if args.start and not args.once:
                raise ValueError("Explicit backfill dates require --once")
        if args.command == "publish":
            from imhear_market_data.broker import Sender, broker_config

            if args.create_topic:
                from confluent_kafka import KafkaError, KafkaException
                from confluent_kafka.admin import AdminClient, NewTopic

                admin = AdminClient(broker_config())
                for future in admin.create_topics(
                    [NewTopic(TOPIC, num_partitions=3, replication_factor=1)],
                    request_timeout=20,
                ).values():
                    try:
                        future.result()
                    except KafkaException as exc:
                        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                            raise
            sender = Sender(TOPIC)
        if hasattr(args, "interval") and not 1 <= args.interval <= 86400:
            raise ValueError("Polling interval must be 1..86400 seconds")
        failures = 0
        while True:
            db = None
            try:
                db = connect()
                store = DartStore(db)
                if args.command == "init":
                    migrate(db)
                    print(json.dumps({"schema": "dart", "ready": True}))
                    return 0
                if args.command == "sync-corporations":
                    print(json.dumps({"corporations": store.corporations(client.corporations())}))
                    return 0
                if args.command == "collect":
                    today = datetime.now(ZoneInfo("Asia/Seoul")).date()
                    result = collect(
                        client,
                        store,
                        args.start or today - timedelta(days=args.lookback_days),
                        args.end or today,
                        corp_code=args.corp_code,
                        max_pages=args.max_pages,
                    )
                else:
                    result = {"published": store.publish(sender)}
                print(json.dumps(result), flush=True)
                failures = 0
            except DartError as exc:
                if not exc.retryable or getattr(args, "once", False):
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
                if db is not None:
                    db.close()
            if args.once:
                return 0
            time.sleep(min(300, 2 ** min(failures, 8)) if failures else args.interval)
    except KeyboardInterrupt:
        return 0
    except Exception as exc:
        # Exception tracebacks can include credential-bearing httpx request URLs.
        code = exc.code if isinstance(exc, DartError) else type(exc).__name__
        print(json.dumps({"status": "failed", "code": code}), file=sys.stderr)
        return 2
    finally:
        if client:
            client.close()


if __name__ == "__main__":
    sys.exit(main())
