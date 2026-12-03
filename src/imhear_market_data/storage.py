"""Atomic raw trades, mutable minute bars and an at-least-once outbox."""

import hashlib
import json
import os
from collections import defaultdict
from datetime import UTC
from pathlib import Path

import pymysql
from pymysql.cursors import DictCursor

from imhear_market_data.ticks import Tick


def crash_at(point: str, enabled: str | None) -> None:
    if point == enabled:
        os._exit(86)


def connect():
    return pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "127.0.0.1"),
        port=int(os.environ.get("MYSQL_PORT", "13306")),
        user=os.environ.get("MYSQL_USER", "market_data"),
        password=os.environ.get("MYSQL_PASSWORD", "local-development-only"),
        database=os.environ.get("MYSQL_DATABASE", "market_data"),
        cursorclass=DictCursor,
        autocommit=False,
        connect_timeout=10,
        read_timeout=30,
        write_timeout=30,
        charset="utf8mb4",
    )


def migrate(connection) -> None:
    with connection.cursor() as cursor:
        cursor.execute("SELECT GET_LOCK('imhear_schema_migration', 30) AS acquired")
        if cursor.fetchone()["acquired"] != 1:
            raise RuntimeError("Migration lock unavailable")
        try:
            cursor.execute("""CREATE TABLE IF NOT EXISTS schema_migrations (
                name VARCHAR(128) PRIMARY KEY, checksum CHAR(64) NOT NULL)""")
            for path in sorted(Path(__file__).with_name("migrations").glob("*.sql")):
                sql = path.read_text()
                checksum = hashlib.sha256(sql.encode()).hexdigest()
                cursor.execute("SELECT checksum FROM schema_migrations WHERE name=%s", (path.name,))
                previous = cursor.fetchone()
                if previous:
                    if previous["checksum"] != checksum:
                        raise ValueError("Applied migration checksum changed")
                    continue
                for statement in sql.split(";"):
                    if statement.strip():
                        cursor.execute(statement)
                cursor.execute(
                    "INSERT INTO schema_migrations VALUES (%s,%s)", (path.name, checksum)
                )
                connection.commit()
        finally:
            connection.commit()
            cursor.execute("SELECT RELEASE_LOCK('imhear_schema_migration')")


def bar_payload(bar: dict) -> dict:
    minute = bar["minute"].replace(tzinfo=UTC).isoformat()
    identity = f"{bar['dataset']}:{bar['symbol']}:{minute}:{bar['version']}"
    return {
        "eventId": hashlib.sha256(identity.encode()).hexdigest(),
        "schemaVersion": 1,
        "type": "minuteBarUpdated",
        "dataset": bar["dataset"],
        "market": "KRX",
        "symbol": bar["symbol"],
        "minute": minute,
        "open": str(bar["open_price"]),
        "high": str(bar["high_price"]),
        "low": str(bar["low_price"]),
        "close": str(bar["close_price"]),
        "volume": bar["volume"],
        "version": bar["version"],
        "status": "provisional",
    }


def store_batch(connection, ticks: list[Tick], failpoint: str | None = None) -> int:
    if not ticks or len(ticks) > 1000:
        raise ValueError("Batch size must be 1..1000")
    unique = {}
    for tick in ticks:
        previous = unique.setdefault(tick.event_id, tick)
        if previous.fingerprint != tick.fingerprint:
            raise ValueError("Conflicting trade identity in batch")
    groups = defaultdict(list)
    for tick in unique.values():
        groups[(tick.dataset, tick.symbol, tick.minute)].append(tick)
    inserted = 0
    connection.begin()
    try:
        with connection.cursor() as cursor:
            for key, candidates in sorted(groups.items()):
                cursor.execute(
                    """INSERT INTO bars (dataset,symbol,minute) VALUES (%s,%s,%s)
                    ON DUPLICATE KEY UPDATE version=version""",
                    key,
                )
                cursor.execute(
                    "SELECT * FROM bars WHERE dataset=%s AND symbol=%s AND minute=%s FOR UPDATE",
                    key,
                )
                bar = cursor.fetchone()
                placeholders = ",".join(["%s"] * len(candidates))
                cursor.execute(
                    f"SELECT event_id,fingerprint FROM ticks WHERE event_id IN ({placeholders})"
                    " FOR UPDATE",
                    [tick.event_id for tick in candidates],
                )
                existing = {row["event_id"]: row["fingerprint"] for row in cursor.fetchall()}
                new_ticks = []
                for tick in candidates:
                    prior = existing.get(tick.event_id)
                    if prior and prior != tick.fingerprint:
                        raise ValueError("Stored trade identity conflicts with input")
                    if prior is None:
                        new_ticks.append(tick)
                if not new_ticks:
                    continue
                cursor.executemany(
                    "INSERT INTO ticks VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    [
                        (
                            t.event_id,
                            t.fingerprint,
                            t.dataset,
                            t.symbol,
                            t.event_time.replace(tzinfo=None),
                            t.received_at.replace(tzinfo=None),
                            t.cumulative_volume,
                            t.price,
                            t.volume,
                            t.wire().decode(),
                        )
                        for t in new_ticks
                    ],
                )
                for tick in new_ticks:
                    order = (tick.event_time.replace(tzinfo=None), tick.cumulative_volume)
                    if bar["first_time"] is None:
                        bar.update(
                            open_price=tick.price,
                            close_price=tick.price,
                            high_price=tick.price,
                            low_price=tick.price,
                            first_time=order[0],
                            first_cumulative=order[1],
                            last_time=order[0],
                            last_cumulative=order[1],
                        )
                    if order < (bar["first_time"], bar["first_cumulative"]):
                        bar.update(
                            open_price=tick.price, first_time=order[0], first_cumulative=order[1]
                        )
                    if order > (bar["last_time"], bar["last_cumulative"]):
                        bar.update(
                            close_price=tick.price, last_time=order[0], last_cumulative=order[1]
                        )
                    bar["high_price"] = max(bar["high_price"], tick.price)
                    bar["low_price"] = min(bar["low_price"], tick.price)
                    bar["volume"] += tick.volume
                bar["version"] += 1
                cursor.execute(
                    """UPDATE bars SET open_price=%s,high_price=%s,low_price=%s,close_price=%s,
                    volume=%s,first_time=%s,first_cumulative=%s,last_time=%s,last_cumulative=%s,
                    version=%s WHERE dataset=%s AND symbol=%s AND minute=%s""",
                    tuple(
                        bar[name]
                        for name in (
                            "open_price",
                            "high_price",
                            "low_price",
                            "close_price",
                            "volume",
                            "first_time",
                            "first_cumulative",
                            "last_time",
                            "last_cumulative",
                            "version",
                        )
                    )
                    + key,
                )
                payload = bar_payload(bar)
                cursor.execute(
                    "INSERT INTO outbox (event_id,dataset,symbol,payload) VALUES (%s,%s,%s,%s)",
                    (payload["eventId"], key[0], key[1], json.dumps(payload)),
                )
                inserted += len(new_ticks)
        crash_at("before-db-commit", failpoint)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    crash_at("after-db-commit", failpoint)
    return inserted


def publish_outbox(connection, send, dataset: str, failpoint: str | None = None) -> int:
    connection.begin()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """SELECT event_id,symbol,payload FROM outbox
                WHERE dataset=%s AND sent_at IS NULL
                ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""",
                (dataset,),
            )
            row = cursor.fetchone()
            if not row:
                connection.commit()
                return 0
            send(row["symbol"], row["payload"].encode())
            crash_at("after-outbox-send", failpoint)
            cursor.execute(
                "UPDATE outbox SET sent_at=UTC_TIMESTAMP(6) WHERE event_id=%s", (row["event_id"],)
            )
        connection.commit()
        return 1
    except BaseException:
        connection.rollback()
        raise
