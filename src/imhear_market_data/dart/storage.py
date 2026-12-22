"""Document + immutable revision event commit together; publishing is at-least-once."""

import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path

from imhear_market_data.dart.client import Document

TOPIC = "imhear.disclosures.dart.v1"


def migrate(db):
    sql = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
    checksum = hashlib.sha256(sql.encode()).hexdigest()
    with db.cursor() as cur:
        cur.execute("SELECT GET_LOCK('dart_schema', 10) AS acquired")
        if cur.fetchone()["acquired"] != 1:
            raise RuntimeError("DART migration lock unavailable")
        try:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS dart_schema "
                "(version INT PRIMARY KEY, checksum CHAR(64) NOT NULL)"
            )
            cur.execute("SELECT checksum FROM dart_schema WHERE version=1")
            previous = cur.fetchone()
            if previous and previous["checksum"] != checksum:
                raise ValueError("Applied DART schema checksum differs")
            if not previous:
                for statement in sql.split(";"):
                    if statement.strip():
                        cur.execute(statement)
                cur.execute("INSERT INTO dart_schema VALUES (1,%s)", (checksum,))
            db.commit()
        finally:
            cur.execute("SELECT RELEASE_LOCK('dart_schema')")
            db.commit()


class DartStore:
    def __init__(self, db):
        self.db = db

    def save_page(self, documents: list[Document]) -> int:
        changed = 0
        try:
            with self.db.cursor() as cur:
                # Consistent row lock order prevents overlapping collectors deadlocking a page.
                for doc in sorted(documents, key=lambda d: d.item.rcept_no):
                    item = doc.item
                    now = doc.collected_at.astimezone(UTC).replace(tzinfo=None)
                    cur.execute(
                        "INSERT INTO dart_disclosures "
                        "(receipt_no,corp_code,stock_code,title,receipt_date,fingerprint,revision,"
                        "payload,first_collected_at,last_collected_at) "
                        "VALUES (%s,%s,%s,%s,%s,%s,1,%s,%s,%s) "
                        "ON DUPLICATE KEY UPDATE receipt_no=receipt_no",
                        (
                            item.rcept_no,
                            item.corp_code,
                            item.stock_code or None,
                            item.report_nm,
                            item.rcept_dt,
                            doc.fingerprint,
                            json.dumps(doc.raw, ensure_ascii=False),
                            now,
                            now,
                        ),
                    )
                    inserted = cur.rowcount == 1
                    cur.execute(
                        "SELECT fingerprint,revision,last_collected_at FROM dart_disclosures "
                        "WHERE receipt_no=%s FOR UPDATE",
                        (item.rcept_no,),
                    )
                    current = cur.fetchone()
                    if not inserted and now < current["last_collected_at"]:
                        continue
                    revision = current["revision"] + int(not inserted)
                    if not inserted and current["fingerprint"] == doc.fingerprint:
                        cur.execute(
                            "UPDATE dart_disclosures SET "
                            "last_collected_at=GREATEST(last_collected_at,%s) WHERE receipt_no=%s",
                            (now, item.rcept_no),
                        )
                        continue
                    event = doc.event(revision)
                    cur.execute(
                        "UPDATE dart_disclosures SET corp_code=%s,stock_code=%s,title=%s,"
                        "receipt_date=%s,fingerprint=%s,revision=%s,payload=%s,"
                        "last_collected_at=%s WHERE receipt_no=%s",
                        (
                            item.corp_code,
                            item.stock_code or None,
                            item.report_nm,
                            item.rcept_dt,
                            doc.fingerprint,
                            revision,
                            json.dumps(doc.raw, ensure_ascii=False),
                            now,
                            item.rcept_no,
                        ),
                    )
                    cur.execute(
                        "INSERT INTO dart_outbox (event_id,partition_key,payload,created_at) "
                        "VALUES (%s,%s,%s,%s)",
                        (
                            event["eventId"],
                            item.corp_code,
                            json.dumps(event, ensure_ascii=False),
                            now,
                        ),
                    )
                    changed += 1
            self.db.commit()
            return changed
        except BaseException:
            self.db.rollback()
            raise

    def complete(self, start: date, end: date, corp_code: str, *, scope: str | None = None):
        try:
            with self.db.cursor() as cur:
                cur.execute(
                    "INSERT INTO dart_checkpoints VALUES (%s,%s,%s,%s) ON DUPLICATE KEY UPDATE "
                    "scanned_from=VALUES(scanned_from),scanned_through=VALUES(scanned_through),"
                    "completed_at=VALUES(completed_at)",
                    (
                        f"dart:{scope or corp_code or 'all'}",
                        start,
                        end,
                        datetime.now(UTC).replace(tzinfo=None),
                    ),
                )
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def corporations(self, rows: list[dict]) -> int:
        try:
            with self.db.cursor() as cur:
                cur.executemany(
                    "INSERT INTO dart_corporations VALUES (%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE "
                    "stock_code=VALUES(stock_code),name=VALUES(name),modified_on=VALUES(modified_on),collected_at=VALUES(collected_at)",
                    [
                        (
                            r["corp_code"],
                            r["stock_code"],
                            r["name"],
                            r["modified"],
                            datetime.now(UTC).replace(tzinfo=None),
                        )
                        for r in rows
                    ],
                )
            self.db.commit()
            return len(rows)
        except BaseException:
            self.db.rollback()
            raise

    def publish(self, sender, batch_size=100) -> int:
        if not 1 <= batch_size <= 1000:
            raise ValueError("Invalid outbox batch size")
        # A single publisher lock preserves revision order across concurrent processes.
        with self.db.cursor() as cur:
            cur.execute("SELECT GET_LOCK('dart_outbox', 0) AS acquired")
            if cur.fetchone()["acquired"] != 1:
                self.db.rollback()
                return 0
            try:
                cur.execute(
                    "SELECT id,partition_key,payload FROM dart_outbox "
                    "WHERE published_at IS NULL ORDER BY id LIMIT %s",
                    (batch_size,),
                )
                rows = cur.fetchall()
                for row in rows:
                    payload = row["payload"]
                    sender.send(
                        row["partition_key"],
                        payload.encode() if isinstance(payload, str) else payload,
                    )
                # Publisher lock serializes delivery without holding source-write locks.
                for row in rows:
                    cur.execute(
                        "UPDATE dart_outbox SET published_at=UTC_TIMESTAMP(6) WHERE id=%s",
                        (row["id"],),
                    )
                self.db.commit()
                return len(rows)
            except BaseException:
                self.db.rollback()
                raise
            finally:
                cur.execute("SELECT RELEASE_LOCK('dart_outbox')")
                self.db.commit()
