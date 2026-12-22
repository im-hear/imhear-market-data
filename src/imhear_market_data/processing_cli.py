"""Run DATA projections independently from raw ingestion and HTTP serving."""

import argparse
import json
import logging
import os
import signal
import time
from datetime import UTC, date, datetime
from pathlib import Path

from dotenv import load_dotenv

from imhear_market_data.alerts import Policy, set_reference
from imhear_market_data.broker import Sender, consumer, ensure_topics
from imhear_market_data.processing import initialize, publish_one, read_bars
from imhear_market_data.processing_worker import consume_one, ensure_event_topic, event_topic
from imhear_market_data.quote_cache import cache_client, quote_view, recover_quote
from imhear_market_data.settings import tick_source
from imhear_market_data.storage import connect


def policy_from_env():
    return Policy(
        int(os.getenv("QUOTE_MAX_AGE_SECONDS", "30")),
        int(os.getenv("ALERT_COOLDOWN_SECONDS", "300")),
        int(os.getenv("ALERT_BASE_TOLERANCE_SECONDS", "60")),
    )


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--env-file", type=Path)
    p.add_argument("--dataset", required=True)
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    worker = sub.add_parser("consume")
    worker.add_argument("--group", required=True)
    worker.add_argument("--max-seconds", type=float, default=0)
    worker.add_argument("--enable-provisional-alerts", action="store_true")
    out = sub.add_parser("outbox")
    out.add_argument("--max-seconds", type=float, default=0)
    quote = sub.add_parser("quote")
    quote.add_argument("--symbol", required=True)
    bars = sub.add_parser("bars")
    bars.add_argument("--symbol", required=True)
    bars.add_argument("--start", type=datetime.fromisoformat, required=True)
    bars.add_argument("--end", type=datetime.fromisoformat, required=True)
    bars.add_argument("--interval-minutes", type=int, choices=[1, 5, 15, 30, 60], default=1)
    ref = sub.add_parser("reference")
    ref.add_argument("--symbol", required=True)
    ref.add_argument("--business-date", type=date.fromisoformat, required=True)
    ref.add_argument("--reference-date", type=date.fromisoformat, required=True)
    ref.add_argument("--price", required=True)
    ref.add_argument(
        "--extra-closed-date",
        action="append",
        type=date.fromisoformat,
        default=[],
        help="Additional confirmed KRX closure (YYYY-MM-DD). Repeat for multiple dates.",
    )
    return p


def run(args):
    if args.env_file:
        if not args.env_file.is_file():
            raise ValueError("Missing env file")
        load_dotenv(args.env_file, override=False)
    db = connect()
    cache = None
    client = None
    try:
        if args.command == "init":
            initialize(db)
            ensure_topics(args.dataset)
            ensure_event_topic(args.dataset)
        elif args.command == "reference":
            set_reference(
                db,
                args.dataset,
                args.symbol,
                args.business_date,
                args.reference_date,
                args.price,
                extra_closed=frozenset(args.extra_closed_date),
            )
        elif args.command == "bars":
            from imhear_market_data.chart import aggregate_bars, validate_range

            validate_range(args.start, args.end, args.interval_minutes)
            bars = read_bars(db, args.dataset, args.symbol, args.start, args.end)
            print(
                json.dumps(
                    {
                        "dataset": args.dataset,
                        "symbol": args.symbol,
                        "source": tick_source(args.dataset),
                        "coverage": "unknown",
                        "bars": aggregate_bars(bars, args.interval_minutes),
                    }
                )
            )
        elif args.command == "quote":
            cache = cache_client()
            print(
                json.dumps(
                    quote_view(
                        recover_quote(db, cache, args.dataset, args.symbol),
                        datetime.now(UTC),
                        policy_from_env().max_age_seconds,
                    )
                )
            )
        else:
            if args.max_seconds < 0:
                raise ValueError("Negative run duration")
            end = time.monotonic() + args.max_seconds if args.max_seconds else float("inf")
            if args.command == "consume":
                # Separate group prevents competition with #18 raw consumer.
                client = consumer(args.dataset, args.group)
                cache = cache_client()
                policy = policy_from_env() if args.enable_provisional_alerts else None
                while time.monotonic() < end:
                    result = consume_one(client, db, cache, args.dataset, policy)
                    if result["input"]:
                        print(json.dumps(result), flush=True)
            else:
                sender = Sender(event_topic(args.dataset))
                while time.monotonic() < end:
                    if not publish_one(db, args.dataset, sender.send):
                        time.sleep(0.25)
    finally:
        if client is not None:
            client.close()
        if cache is not None:
            cache.close()
        db.close()


def main():
    args = parser().parse_args()

    def stop(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        run(args)
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        logging.error(
            "processing_failed command=%s error_type=%s", args.command, type(exc).__name__
        )
        return 1
    return 0
