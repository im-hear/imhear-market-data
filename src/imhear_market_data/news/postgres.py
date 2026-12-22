"""News revisions, many-to-many keyword associations and independent outbox publication."""

import hashlib
import json
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from psycopg.pq import TransactionStatus
from psycopg.types.json import Json

from imhear_market_data.documents.postgres import migrate_schema, publish_outbox
from imhear_market_data.news.client import NewsError, target
from imhear_market_data.news.events import article_payload, revision_event

TOPIC = "imhear.news.naver.v1"


def migrate(db):
    migrate_schema(db, "news", Path(__file__).with_name("postgres_schema.sql"))
    migrate_schema(db, "news", Path(__file__).with_name("postgres_schema_v2.sql"), version=2)
    migrate_schema(db, "news", Path(__file__).with_name("postgres_schema_v3.sql"), version=3)
    migrate_schema(db, "news", Path(__file__).with_name("postgres_schema_v4.sql"), version=4)
    migrate_schema(db, "news", Path(__file__).with_name("postgres_schema_v5.sql"), version=5)


class NewsStore:
    def __init__(self, db):
        if db.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError("NewsStore requires an idle, dedicated connection")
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
                    "ON CONFLICT (app_hash,request_day) DO NOTHING",
                    (key, day),
                )
                cur.execute(
                    "SELECT calls FROM naver_news_budget "
                    "WHERE app_hash=%s AND request_day=%s FOR UPDATE",
                    (key, day),
                )
                if cur.fetchone()["calls"] >= limit:
                    raise NewsError(
                        "local-daily-budget",
                        reset_at=datetime.combine(
                            day + timedelta(days=1), time(), ZoneInfo("Asia/Seoul")
                        ),
                    )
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
                    now = doc.collected_at.astimezone(UTC)
                    snapshot = {**doc.payload(), "searchQuery": query}
                    payload = article_payload(
                        snapshot,
                        {
                            "symbol": symbol,
                            "searchQuery": query,
                            "collectedAt": snapshot["collectedAt"],
                        },
                    )
                    cur.execute(
                        "INSERT INTO naver_news_documents VALUES (%s,%s,%s,1,%s,%s,%s,%s) "
                        "ON CONFLICT (document_id) DO NOTHING",
                        (
                            doc.identity,
                            doc.content()["originalUrl"],
                            doc.fingerprint,
                            doc.published_at.astimezone(UTC),
                            now,
                            now,
                            Json(payload),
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
                                doc.published_at.astimezone(UTC),
                                now,
                                Json(payload),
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
                        "ON CONFLICT (document_id,symbol,query_hash) DO NOTHING",
                        (doc.identity, symbol, query_hash, query),
                    )
                    cur.execute(
                        "INSERT INTO naver_news_search_snapshots VALUES (%s,%s,%s,%s,%s) "
                        "ON CONFLICT (document_id,symbol,query_hash) DO UPDATE SET "
                        "payload=EXCLUDED.payload,collected_at=EXCLUDED.collected_at "
                        "WHERE EXCLUDED.collected_at>=naver_news_search_snapshots.collected_at",
                        (doc.identity, symbol, query_hash, now, Json(snapshot)),
                    )
                    cur.execute(
                        "SELECT s.symbol,s.query_hash,s.search_query,n.collected_at,n.payload "
                        "FROM naver_news_symbols s LEFT JOIN naver_news_search_snapshots n "
                        "ON n.document_id=s.document_id AND n.symbol=s.symbol "
                        "AND n.query_hash=s.query_hash "
                        "WHERE s.document_id=%s ORDER BY s.symbol,s.query_hash",
                        (doc.identity,),
                    )
                    by_symbol = {}
                    for row in cur.fetchall():
                        if row["payload"] is None:
                            raise ValueError("News association snapshot missing")
                        row["snapshot"] = row["payload"]
                        by_symbol.setdefault(row["symbol"], []).append(row)
                    symbols = sorted(by_symbol) if updated else [symbol]
                    article = payload
                    for matched in symbols:
                        event = revision_event(
                            article,
                            by_symbol.get(matched, []),
                            identity=doc.identity,
                            revision=revision,
                            symbol=matched,
                        )
                        event_id = event["eventId"]
                        cur.execute(
                            "INSERT INTO naver_news_outbox "
                            "(event_id,partition_key,payload,created_at) "
                            "VALUES (%s,%s,%s,%s) ON CONFLICT (event_id) DO NOTHING",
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
        now = datetime.now(UTC)
        through = newest.astimezone(UTC) if newest and coverage != "capped" else None
        finished = now if coverage != "capped" else None
        key = hashlib.sha256(f"{symbol}:{query}".encode()).hexdigest()
        try:
            with self.db.cursor() as cur:
                cur.execute(
                    "INSERT INTO naver_news_checkpoints VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT (job_key) DO UPDATE SET scanned_since=EXCLUDED.scanned_since,"
                    "observed_through=COALESCE(EXCLUDED.observed_through,"
                    "naver_news_checkpoints.observed_through),"
                    "completed_at=COALESCE(EXCLUDED.completed_at,naver_news_checkpoints.completed_at),"
                    "last_attempt_at=EXCLUDED.last_attempt_at,coverage=EXCLUDED.coverage",
                    (
                        key,
                        symbol,
                        query,
                        since.astimezone(UTC),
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
        return publish_outbox(self.db, sender, "naver_news_outbox", "naver_news_outbox", batch_size)
