"""Per-target operation state. Uses the source connection that holds the leader lock."""

import hashlib
import re

from psycopg.pq import TransactionStatus

from imhear_market_data.documents.postgres import lock_key
from imhear_market_data.news.client import target


class ScheduleStore:
    def __init__(self, db, targets):
        if db.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError("ScheduleStore requires an idle dedicated connection")
        self.db = db
        self.targets = targets
        self.keys = []
        for row in targets:
            target(row["symbol"], row["query"])
            self.keys.append(hashlib.sha256(f"{row['symbol']}:{row['query']}".encode()).hexdigest())
        if not self.keys or len(set(self.keys)) != len(self.keys):
            raise ValueError("Unique collection targets required")
        self.held = False

    def acquire(self):
        if self.held:
            return True
        with self.db.transaction():
            self.held = self.db.execute(
                "SELECT pg_try_advisory_lock(%s) AS acquired", (lock_key("news:collection"),)
            ).fetchone()["acquired"]
        return self.held

    def release(self):
        if self.held and not self.db.closed and not self.db.broken:
            self.db.rollback()
            with self.db.transaction():
                self.db.execute("SELECT pg_advisory_unlock(%s)", (lock_key("news:collection"),))
        self.held = False

    def register(self, now, *, reset_errors=False):
        with self.db.transaction():
            with self.db.cursor() as cur:
                cur.executemany(
                    "INSERT INTO naver_news_collection_state "
                    "(job_key,symbol,search_query,priority,next_run_at) "
                    "VALUES (%s,%s,%s,%s,%s) ON CONFLICT(job_key) DO UPDATE SET "
                    "priority=EXCLUDED.priority,"
                    "next_run_at=CASE WHEN %s AND naver_news_collection_state.next_run_at IS NULL "
                    "THEN EXCLUDED.next_run_at ELSE naver_news_collection_state.next_run_at END,"
                    "failures=CASE WHEN %s AND naver_news_collection_state.next_run_at IS NULL "
                    "THEN 0 ELSE naver_news_collection_state.failures END",
                    [
                        (
                            key,
                            row["symbol"],
                            row["query"],
                            priority,
                            now,
                            reset_errors,
                            reset_errors,
                        )
                        for priority, (key, row) in enumerate(
                            zip(self.keys, self.targets, strict=True)
                        )
                    ],
                )

    def due(self, now):
        with self.db.transaction():
            return self.db.execute(
                "SELECT * FROM naver_news_collection_state WHERE job_key=ANY(%s) "
                "AND next_run_at<=%s ORDER BY next_run_at,priority LIMIT %s",
                (self.keys, now, len(self.keys)),
            ).fetchall()

    def next_due(self):
        with self.db.transaction():
            return self.db.execute(
                "SELECT min(next_run_at) AS next FROM naver_news_collection_state "
                "WHERE job_key=ANY(%s)",
                (self.keys,),
            ).fetchone()["next"]

    def heartbeat(self):
        with self.db.transaction():
            self.db.execute("SELECT 1")

    def started(self, row, now):
        with self.db.transaction():
            self.db.execute(
                "UPDATE naver_news_collection_state SET last_started_at=%s WHERE job_key=%s",
                (now, row["job_key"]),
            )

    def succeeded(self, row, now, next_run, result):
        with self.db.transaction():
            self.db.execute(
                "UPDATE naver_news_collection_state SET next_run_at=%s,"
                "last_succeeded_at=CASE WHEN %s='capped' THEN last_succeeded_at ELSE %s END,"
                "failures=0,last_error_code=NULL,coverage=%s,observed=%s,changed=%s,events=%s "
                "WHERE job_key=%s",
                (
                    next_run,
                    result["coverage"],
                    now,
                    result["coverage"],
                    result["observed"],
                    result["changed"],
                    result["events"],
                    row["job_key"],
                ),
            )

    def failed(self, row, now, code, next_run):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", code):
            raise ValueError("Unsafe collector error code")
        with self.db.transaction():
            self.db.execute(
                "UPDATE naver_news_collection_state SET next_run_at=%s,"
                "failures=failures+1,last_error_code=%s WHERE job_key=%s",
                (next_run, code, row["job_key"]),
            )
