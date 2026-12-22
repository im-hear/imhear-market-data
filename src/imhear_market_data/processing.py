"""Derived state: symbol lock + processed marker + bar + Outbox in one transaction."""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from imhear_market_data.broker import topic
from imhear_market_data.settings import tick_source
from imhear_market_data.storage import migrate, store_tick
from imhear_market_data.ticks import Tick


def initialize(db):
    migrate(db)
    sql = (Path(__file__).parent / "migrations/001_processing.sql").read_text()
    checksum = hashlib.sha256(sql.encode()).hexdigest()
    with db.cursor() as c:
        c.execute("SELECT GET_LOCK('processing_migration',10) AS acquired")
        if c.fetchone()["acquired"] != 1:
            raise RuntimeError("Migration lock unavailable")
        try:
            c.execute(
                "CREATE TABLE IF NOT EXISTS processing_migrations "
                "(version INT PRIMARY KEY, checksum CHAR(64) NOT NULL)"
            )
            c.execute("SELECT checksum FROM processing_migrations WHERE version=1")
            row = c.fetchone()
            if row and row["checksum"] != checksum:
                raise ValueError("Applied processing migration changed")
            if not row:
                for statement in sql.split(";"):
                    if statement.strip():
                        c.execute(statement)
                c.execute("INSERT INTO processing_migrations VALUES (1,%s)", (checksum,))
            db.commit()
        finally:
            c.execute("SELECT RELEASE_LOCK('processing_migration')")
            db.commit()


def order_key(tick):
    # Fixed-width strings preserve integer precision in Redis Lua as well as Python.
    return tick.event_time.strftime("%Y%m%d%H%M%S%f") + f"{tick.cumulative_volume:016d}"


def enqueue(c, dataset, symbol, kind, identity, data):
    event_id = hashlib.sha256(f"{dataset}:{symbol}:{kind}:{identity}".encode()).hexdigest()
    envelope = {
        "schemaVersion": 1,
        "eventId": event_id,
        "dataset": dataset,
        "symbol": symbol,
        "type": kind,
        "data": data,
    }
    c.execute(
        "INSERT INTO processing_outbox (event_id,dataset,symbol,payload) VALUES (%s,%s,%s,%s)",
        (event_id, dataset, symbol, json.dumps(envelope)),
    )


def process_tick(db, tick: Tick, alert_policy=None, now=None):
    # Raw persistence can already exist from #18. It is not a projection checkpoint.
    store_tick(db, tick)
    try:
        with db.cursor() as c:
            c.execute(
                "INSERT INTO processing_latest (dataset,symbol) VALUES (%s,%s) "
                "ON DUPLICATE KEY UPDATE symbol=VALUES(symbol)",
                (tick.dataset, tick.symbol),
            )
            c.execute(
                "SELECT payload FROM processing_latest WHERE dataset=%s AND symbol=%s FOR UPDATE",
                (tick.dataset, tick.symbol),
            )
            payload = c.fetchone()["payload"]
            previous = Tick.from_wire(payload.encode()) if payload else None
            c.execute(
                "SELECT fingerprint FROM processing_seen WHERE event_id=%s FOR UPDATE",
                (tick.event_id,),
            )
            seen = c.fetchone()
            if seen:
                if seen["fingerprint"] != tick.fingerprint:
                    raise ValueError("Projection identity conflict")
                db.commit()
                return 0
            c.execute(
                "INSERT INTO processing_seen VALUES (%s,%s)", (tick.event_id, tick.fingerprint)
            )
            is_latest = previous is None or order_key(tick) > order_key(previous)
            if is_latest:
                c.execute(
                    "UPDATE processing_latest SET payload=%s WHERE dataset=%s AND symbol=%s",
                    (tick.wire().decode(), tick.dataset, tick.symbol),
                )
                if tick_source(tick.dataset) == "kiwoom-ticks":
                    # A new execution advances freshness even when its price is unchanged.
                    # Keep the snapshot and its notification in the same DB transaction.
                    enqueue(
                        c,
                        tick.dataset,
                        tick.symbol,
                        "quote.updated",
                        tick.event_id,
                        {
                            "sourceEventId": tick.event_id,
                            "market": tick.market,
                            "price": format(tick.price, ".0f"),
                            "currency": "KRW",
                            "asOf": tick.event_time.isoformat(),
                            "receivedAt": tick.received_at.isoformat(),
                            "source": "kiwoom-ticks",
                            "orderKey": order_key(tick),
                            "sample": tick.dataset.startswith("replay-"),
                            "coverage": "unknown",
                        },
                    )
            minute = tick.minute
            c.execute(
                "SELECT payload FROM processing_bars WHERE dataset=%s AND symbol=%s "
                "AND minute=%s FOR UPDATE",
                (tick.dataset, tick.symbol, minute),
            )
            row = c.fetchone()
            key = order_key(tick)
            price = str(tick.price)
            if row:
                bar = json.loads(row["payload"])
                if key < bar["firstOrder"]:
                    bar["open"] = price
                    bar["firstOrder"] = key
                if key > bar["lastOrder"]:
                    bar["close"] = price
                    bar["lastOrder"] = key
                bar["high"] = str(max(Decimal(bar["high"]), tick.price))
                bar["low"] = str(min(Decimal(bar["low"]), tick.price))
                bar["volume"] += tick.volume
                bar["version"] += 1
            else:
                bar = {
                    "start": minute.replace(tzinfo=UTC).isoformat(),
                    "intervalSeconds": 60,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": tick.volume,
                    "version": 1,
                    "firstOrder": key,
                    "lastOrder": key,
                    # PROVISIONAL POLICY: no calendar/watermark; do not claim complete coverage.
                    "status": "provisional",
                    "coverage": "unknown",
                    "source": tick_source(tick.dataset),
                }
            c.execute(
                "INSERT INTO processing_bars VALUES (%s,%s,%s,%s) "
                "ON DUPLICATE KEY UPDATE payload=VALUES(payload)",
                (tick.dataset, tick.symbol, minute, json.dumps(bar)),
            )
            enqueue(
                c, tick.dataset, tick.symbol, "bar.updated", f"{bar['start']}:{bar['version']}", bar
            )
            if alert_policy is not None and is_latest:
                from imhear_market_data.alerts import detect

                detect(c, tick, alert_policy, now or datetime.now(UTC))
        db.commit()
        return 1
    except BaseException:
        db.rollback()
        raise


def latest_quote(db, dataset, symbol):
    topic(dataset)
    try:
        with db.cursor() as c:
            c.execute(
                "SELECT payload FROM processing_latest WHERE dataset=%s AND symbol=%s",
                (dataset, symbol),
            )
            row = c.fetchone()
        db.commit()
        return Tick.from_wire(row["payload"].encode()) if row and row["payload"] else None
    except BaseException:
        db.rollback()
        raise


def read_bars(db, dataset, symbol, start, end):
    topic(dataset)
    if (
        start.tzinfo is None
        or end.tzinfo is None
        or not start < end
        or end - start > timedelta(days=7)
    ):
        raise ValueError("Use aware [start,end) within seven days")
    try:
        with db.cursor() as c:
            c.execute(
                "SELECT payload FROM processing_bars WHERE dataset=%s AND symbol=%s "
                "AND minute>=%s AND minute<%s ORDER BY minute",
                (
                    dataset,
                    symbol,
                    start.astimezone(UTC).replace(tzinfo=None),
                    end.astimezone(UTC).replace(tzinfo=None),
                ),
            )
            result = [json.loads(r["payload"]) for r in c.fetchall()]
        db.commit()
        return result
    except BaseException:
        db.rollback()
        raise


def publish_one(db, dataset, send):
    topic(dataset)
    try:
        with db.cursor() as c:
            c.execute(
                "SELECT id,symbol,payload FROM processing_outbox WHERE dataset=%s "
                "AND sent_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
                (dataset,),
            )
            row = c.fetchone()
            if not row:
                db.commit()
                return 0
            # Ack first. A crash before the following commit resends the SAME eventId.
            send(row["symbol"], row["payload"].encode())
            c.execute(
                "UPDATE processing_outbox SET sent_at=UTC_TIMESTAMP(6) WHERE id=%s", (row["id"],)
            )
        db.commit()
        return 1
    except BaseException:
        db.rollback()
        raise
