"""Raw executions only. One transaction per event is the initial baseline."""

import hashlib
import os
from pathlib import Path

import pymysql
from pymysql.cursors import DictCursor

from imhear_market_data.ticks import Tick


def connect():
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "13306")),
        user=os.getenv("MYSQL_USER", "market_data"),
        password=os.environ["MYSQL_PASSWORD"],
        database=os.getenv("MYSQL_DATABASE", "market_data"),
        charset="utf8mb4",
        cursorclass=DictCursor,
        autocommit=False,
        connect_timeout=10,
        read_timeout=30,
        write_timeout=30,
    )


def migrate(db):
    path = Path(__file__).parent / "migrations/001_ingestion.sql"
    sql = path.read_text()
    checksum = hashlib.sha256(sql.encode()).hexdigest()
    with db.cursor() as cur:
        cur.execute("SELECT GET_LOCK('ingestion_migration', 10) AS acquired")
        if cur.fetchone()["acquired"] != 1:
            raise RuntimeError("Migration lock unavailable")
        try:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS ingestion_migrations "
                "(version INT PRIMARY KEY, checksum CHAR(64) NOT NULL)"
            )
            cur.execute("SELECT checksum FROM ingestion_migrations WHERE version=1")
            previous = cur.fetchone()
            if previous:
                if previous["checksum"] != checksum:
                    raise ValueError("Applied migration checksum differs")
            else:
                cur.execute(sql)
                cur.execute("INSERT INTO ingestion_migrations VALUES (1,%s)", (checksum,))
            db.commit()
        finally:
            cur.execute("SELECT RELEASE_LOCK('ingestion_migration')")
            db.commit()


def store_tick(db, tick: Tick) -> int:
    try:
        with db.cursor() as cur:
            # The unique insert serializes competing consumers. Do not use INSERT IGNORE:
            # it would hide both source conflicts and unrelated SQL errors.
            try:
                cur.execute(
                    "INSERT INTO ingestion_ticks "
                    "(event_id,fingerprint,dataset,symbol,event_time,received_at,price,volume,"
                    "cumulative_volume,payload) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (
                        tick.event_id,
                        tick.fingerprint,
                        tick.dataset,
                        tick.symbol,
                        tick.event_time.replace(tzinfo=None),
                        tick.received_at.replace(tzinfo=None),
                        tick.price,
                        tick.volume,
                        tick.cumulative_volume,
                        tick.wire().decode(),
                    ),
                )
                inserted = 1
            except pymysql.err.IntegrityError as exc:
                if exc.args[0] != 1062:
                    raise
                cur.execute(
                    "SELECT fingerprint FROM ingestion_ticks WHERE event_id=%s FOR UPDATE",
                    (tick.event_id,),
                )
                if cur.fetchone()["fingerprint"] != tick.fingerprint:
                    raise ValueError("Source event identity conflict") from None
                inserted = 0
        db.commit()
        return inserted
    except BaseException:
        db.rollback()
        raise
