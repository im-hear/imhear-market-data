"""PostgreSQL disclosure revisions and immutable outbox events commit together."""

import json
from datetime import UTC, date, datetime
from pathlib import Path

from psycopg.types.json import Json

from imhear_market_data.dart.client import Document
from imhear_market_data.documents.postgres import migrate_schema, publish_outbox

TOPIC = "imhear.disclosures.dart.v1"


def migrate(db):
    migrate_schema(db, "dart", Path(__file__).with_name("postgres_schema.sql"))
    migrate_schema(db, "dart", Path(__file__).with_name("postgres_schema_v2.sql"), version=2)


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
                    now = doc.collected_at.astimezone(UTC)
                    cur.execute(
                        "INSERT INTO dart_disclosures "
                        "(receipt_no,corp_code,stock_code,title,receipt_date,fingerprint,revision,"
                        "payload,first_collected_at,last_collected_at) "
                        "VALUES (%s,%s,%s,%s,%s,%s,1,%s,%s,%s) "
                        "ON CONFLICT (receipt_no) DO NOTHING",
                        (
                            item.rcept_no,
                            item.corp_code,
                            item.stock_code or None,
                            item.report_nm,
                            item.rcept_dt,
                            doc.fingerprint,
                            Json(doc.raw),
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
                            Json(doc.raw),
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
                    "INSERT INTO dart_checkpoints VALUES (%s,%s,%s,%s) "
                    "ON CONFLICT (job_key) DO UPDATE SET "
                    "scanned_from=EXCLUDED.scanned_from,scanned_through=EXCLUDED.scanned_through,"
                    "completed_at=EXCLUDED.completed_at",
                    (
                        f"dart:{scope or corp_code or 'all'}",
                        start,
                        end,
                        datetime.now(UTC),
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
                    "INSERT INTO dart_corporations VALUES (%s,%s,%s,%s,%s) "
                    "ON CONFLICT (corp_code) DO UPDATE SET "
                    "stock_code=EXCLUDED.stock_code,name=EXCLUDED.name,"
                    "modified_on=EXCLUDED.modified_on,collected_at=EXCLUDED.collected_at",
                    [
                        (
                            r["corp_code"],
                            r["stock_code"],
                            r["name"],
                            r["modified"],
                            datetime.now(UTC),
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
        return publish_outbox(self.db, sender, "dart_outbox", "dart_outbox", batch_size)
