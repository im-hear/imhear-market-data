"""News revisions, many-to-many keyword associations and independent outbox publication."""

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from imhear_market_data.news.client import NewsError, target

TOPIC = "imhear.news.naver.v1"


def migrate(db):
    with db.cursor() as cur:
        cur.execute("SELECT GET_LOCK('naver_news_schema', 10) AS acquired")
        if cur.fetchone()["acquired"] != 1:
            raise RuntimeError("News migration lock unavailable")
        try:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS naver_news_schema "
                "(version INT PRIMARY KEY, checksum CHAR(64) NOT NULL)"
            )
            for version, filename in [(1, "schema.sql"), (2, "002_search_snapshot.sql")]:
                sql = Path(__file__).with_name(filename).read_text(encoding="utf-8")
                checksum = hashlib.sha256(sql.encode()).hexdigest()
                cur.execute("SELECT checksum FROM naver_news_schema WHERE version=%s", (version,))
                previous = cur.fetchone()
                if previous and previous["checksum"] != checksum:
                    raise ValueError("Applied news schema checksum differs")
                if not previous:
                    for statement in sql.split(";"):
                        if statement.strip():
                            cur.execute(statement)
                    cur.execute("INSERT INTO naver_news_schema VALUES (%s,%s)", (version, checksum))
                db.commit()
        finally:
            cur.execute("SELECT RELEASE_LOCK('naver_news_schema')")
            db.commit()


class NewsStore:
    def __init__(self, db):
        self.db = db

    def reserve_request(self, app_id: str, limit: int):
        if not 1 <= limit <= 25000:
            raise ValueError("Daily request budget must be 1..25000")
        day = datetime.now(ZoneInfo("Asia/Seoul")).date()
        key = hashlib.sha256(app_id.encode()).hexdigest()
        try:
            with self.db.cursor() as cur:
                cur.execute(
                    "INSERT INTO naver_news_budget VALUES (%s,%s,0) "
                    "ON DUPLICATE KEY UPDATE calls=calls",
                    (key, day),
                )
                cur.execute(
                    "SELECT calls FROM naver_news_budget "
                    "WHERE app_hash=%s AND request_day=%s FOR UPDATE",
                    (key, day),
                )
                if cur.fetchone()["calls"] >= limit:
                    raise NewsError("local-daily-budget")
                cur.execute(
                    "UPDATE naver_news_budget SET calls=calls+1 "
                    "WHERE app_hash=%s AND request_day=%s",
                    (key, day),
                )
            # Reserve before sending. Crashes can overcount, never reset the safety budget.
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def save_page(self, documents, symbol: str, query: str):
        target(symbol, query)
        query_hash = hashlib.sha256(query.encode()).hexdigest()
        changed, events = 0, 0
        try:
            with self.db.cursor() as cur:
                for doc in sorted(documents, key=lambda d: d.identity):
                    now = doc.collected_at.astimezone(UTC).replace(tzinfo=None)
                    snapshot = {**doc.payload(), "searchQuery": query}
                    snapshot_json = json.dumps(snapshot, ensure_ascii=False)
                    payload = snapshot_json
                    cur.execute(
                        "INSERT INTO naver_news_documents VALUES (%s,%s,%s,1,%s,%s,%s,%s) "
                        "ON DUPLICATE KEY UPDATE document_id=document_id",
                        (
                            doc.identity,
                            doc.content()["originalUrl"],
                            doc.fingerprint,
                            doc.published_at.replace(tzinfo=None),
                            now,
                            now,
                            payload,
                        ),
                    )
                    inserted = cur.rowcount == 1
                    cur.execute(
                        "SELECT revision,fingerprint,last_collected_at,payload "
                        "FROM naver_news_documents WHERE document_id=%s FOR UPDATE",
                        (doc.identity,),
                    )
                    current = cur.fetchone()
                    updated = inserted or (
                        now >= current["last_collected_at"]
                        and doc.fingerprint != current["fingerprint"]
                    )
                    revision = current["revision"] + int(updated and not inserted)
                    if updated:
                        cur.execute(
                            "UPDATE naver_news_documents SET fingerprint=%s,revision=%s,"
                            "published_at=%s,last_collected_at=%s,payload=%s WHERE document_id=%s",
                            (
                                doc.fingerprint,
                                revision,
                                doc.published_at.replace(tzinfo=None),
                                now,
                                payload,
                                doc.identity,
                            ),
                        )
                        changed += 1
                    else:
                        payload = current["payload"]
                        cur.execute(
                            "UPDATE naver_news_documents SET "
                            "last_collected_at=GREATEST(last_collected_at,%s) WHERE document_id=%s",
                            (now, doc.identity),
                        )
                    cur.execute(
                        "INSERT INTO naver_news_symbols VALUES (%s,%s,%s,%s) "
                        "ON DUPLICATE KEY UPDATE search_query=search_query",
                        (doc.identity, symbol, query_hash, query),
                    )
                    cur.execute(
                        "INSERT INTO naver_news_search_snapshots VALUES (%s,%s,%s,%s,%s) "
                        "ON DUPLICATE KEY UPDATE payload=IF(VALUES(collected_at)>=collected_at,"
                        "VALUES(payload),payload),collected_at=GREATEST(collected_at,VALUES(collected_at))",
                        (doc.identity, symbol, query_hash, now, snapshot_json),
                    )
                    if updated:
                        cur.execute(
                            "SELECT DISTINCT symbol FROM naver_news_symbols "
                            "WHERE document_id=%s ORDER BY symbol",
                            (doc.identity,),
                        )
                        symbols = [r["symbol"] for r in cur.fetchall()]
                    else:
                        symbols = [symbol]
                    for matched in symbols:
                        event = json.loads(
                            snapshot_json if now >= current["last_collected_at"] else payload
                        )
                        event_id = f"naver-news:{doc.identity}:{revision}:{matched}"
                        event.update(
                            eventId=event_id,
                            version=revision,
                            symbol=matched,
                            association="configured-search-query",
                        )
                        cur.execute(
                            "INSERT INTO naver_news_outbox "
                            "(event_id,partition_key,payload,created_at) "
                            "VALUES (%s,%s,%s,%s) ON DUPLICATE KEY UPDATE event_id=event_id",
                            (event_id, matched, json.dumps(event, ensure_ascii=False), now),
                        )
                        events += int(cur.rowcount == 1)
            self.db.commit()
            return {"changed": changed, "events": events}
        except BaseException:
            self.db.rollback()
            raise

    def complete(self, symbol, query, since, newest, coverage):
        if coverage not in {"window", "available-results", "capped"}:
            raise ValueError("Invalid search coverage")
        now = datetime.now(UTC).replace(tzinfo=None)
        through = (
            newest.astimezone(UTC).replace(tzinfo=None) if newest and coverage != "capped" else None
        )
        finished = now if coverage != "capped" else None
        key = hashlib.sha256(f"{symbol}:{query}".encode()).hexdigest()
        try:
            with self.db.cursor() as cur:
                cur.execute(
                    "INSERT INTO naver_news_checkpoints VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON DUPLICATE KEY UPDATE scanned_since=VALUES(scanned_since),"
                    "observed_through=COALESCE(VALUES(observed_through),observed_through),"
                    "completed_at=COALESCE(VALUES(completed_at),completed_at),"
                    "last_attempt_at=VALUES(last_attempt_at),coverage=VALUES(coverage)",
                    (
                        key,
                        symbol,
                        query,
                        since.astimezone(UTC).replace(tzinfo=None),
                        through,
                        finished,
                        now,
                        coverage,
                    ),
                )
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def publish(self, sender, batch_size=100):
        if not 1 <= batch_size <= 1000:
            raise ValueError("Invalid news outbox batch size")
        with self.db.cursor() as cur:
            cur.execute("SELECT GET_LOCK('naver_news_outbox', 0) AS acquired")
            if cur.fetchone()["acquired"] != 1:
                self.db.rollback()
                return 0
            try:
                cur.execute(
                    "SELECT id,partition_key,payload FROM naver_news_outbox "
                    "WHERE published_at IS NULL ORDER BY id LIMIT %s",
                    (batch_size,),
                )
                rows = cur.fetchall()
                for row in rows:
                    data = row["payload"]
                    sender.send(
                        row["partition_key"], data.encode() if isinstance(data, str) else data
                    )
                # Named lock excludes other publishers; network delivery must not hold
                # row/gap locks that block ingestion during a Kafka outage.
                for row in rows:
                    cur.execute(
                        "UPDATE naver_news_outbox SET published_at=UTC_TIMESTAMP(6) WHERE id=%s",
                        (row["id"],),
                    )
                self.db.commit()
                return len(rows)
            except BaseException:
                self.db.rollback()
                raise
            finally:
                cur.execute("SELECT RELEASE_LOCK('naver_news_outbox')")
                self.db.commit()
