"""Per-target operation state. Uses the source connection that holds the leader lock."""

import hashlib
import re
from datetime import timedelta

from psycopg.pq import TransactionStatus

from imhear_market_data.documents.postgres import lock_key
from imhear_market_data.news.client import target


class ScheduleStore:
    def __init__(self, db, targets, *, app_id=""):
        if db.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError("ScheduleStore requires an idle dedicated connection")
        self.db = db
        self.targets = targets
        self.app_hash = hashlib.sha256(app_id.encode()).hexdigest()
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
            if reset_errors:
                self.db.execute(
                    "DELETE FROM naver_news_collector_control WHERE app_hash=%s AND blocked",
                    (self.app_hash,),
                )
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

    def replan(self, policy, now):
        # Replan completed scans only: pending retries, permanent pauses and
        # uncertain in-flight claims must retain their durable recovery deadline.
        with self.db.transaction():
            rows = self.db.execute(
                "SELECT job_key,COALESCE(last_completed_at,last_succeeded_at) AS completed_at,"
                "next_run_at FROM naver_news_collection_state "
                "WHERE job_key=ANY(%s) AND next_run_at IS NOT NULL AND failures=0 "
                "AND COALESCE(last_completed_at,last_succeeded_at) IS NOT NULL "
                "AND (last_started_at IS NULL OR "
                "last_started_at<=COALESCE(last_completed_at,last_succeeded_at))",
                (self.keys,),
            ).fetchall()
            changes = []
            for row in rows:
                due = max(now, policy.next_run(row["completed_at"]))
                if due != row["next_run_at"]:
                    changes.append((due, row["job_key"]))
            with self.db.cursor() as cur:
                cur.executemany(
                    "UPDATE naver_news_collection_state SET next_run_at=%s WHERE job_key=%s",
                    changes,
                )
        return len(changes)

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

    def cooldown(self, now):
        with self.db.transaction():
            row = self.db.execute(
                "SELECT * FROM naver_news_collector_control WHERE app_hash=%s", (self.app_hash,)
            ).fetchone()
        if row and row["blocked"]:
            return now + timedelta(seconds=600)
        return (
            row["paused_until"]
            if row and row["paused_until"] and row["paused_until"] > now
            else None
        )

    def pause(self, until, code):
        with self.db.transaction():
            self.db.execute(
                "INSERT INTO naver_news_collector_control (app_hash,paused_until,blocked,reason) "
                "VALUES (%s,%s,%s,%s) ON CONFLICT(app_hash) DO UPDATE SET "
                "paused_until=GREATEST(naver_news_collector_control.paused_until,EXCLUDED.paused_until),"
                "blocked=naver_news_collector_control.blocked OR EXCLUDED.blocked,"
                "reason=EXCLUDED.reason",
                (self.app_hash, until, until is None, code),
            )

    def started(self, row, now, *, window_start=None):
        previous = row.get("last_window_end") or row.get("last_succeeded_at")
        gap = previous if previous and window_start and previous < window_start else None
        with self.db.transaction():
            self.db.execute(
                "UPDATE naver_news_collection_state SET last_started_at=%s,next_run_at=%s,"
                "gap_start=CASE WHEN %s::timestamptz IS NULL THEN gap_start "
                "ELSE LEAST(gap_start,%s) END,"
                "gap_end=CASE WHEN %s::timestamptz IS NULL THEN gap_end "
                "ELSE GREATEST(gap_end,%s) END WHERE job_key=%s",
                (now, now + timedelta(seconds=1800), gap, gap, gap, window_start, row["job_key"]),
            )

    def succeeded(self, row, now, next_run, result, *, window_end=None):
        with self.db.transaction():
            return self.db.execute(
                "UPDATE naver_news_collection_state SET next_run_at=%s,last_completed_at=%s,"
                "last_succeeded_at=CASE WHEN %s='capped' OR gap_start IS NOT NULL "
                "THEN last_succeeded_at ELSE %s END,"
                "last_window_end=CASE WHEN %s='capped' THEN last_window_end ELSE %s END,"
                "failures=0,last_error_code=NULL,coverage=CASE WHEN %s='capped' THEN 'capped' "
                "WHEN gap_start IS NOT NULL THEN 'gap' ELSE %s END,"
                "observed=%s,changed=%s,events=%s "
                "WHERE job_key=%s RETURNING coverage,gap_start,gap_end",
                (
                    next_run,
                    now,
                    result["coverage"],
                    now,
                    result["coverage"],
                    window_end or now,
                    result["coverage"],
                    result["coverage"],
                    result["observed"],
                    result["changed"],
                    result["events"],
                    row["job_key"],
                ),
            ).fetchone()

    def failed(self, row, now, code, next_run):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", code):
            raise ValueError("Unsafe collector error code")
        with self.db.transaction():
            return self.db.execute(
                "UPDATE naver_news_collection_state SET next_run_at=%s,"
                "failures=failures+1,last_error_code=%s WHERE job_key=%s",
                (next_run, code, row["job_key"]),
            )
