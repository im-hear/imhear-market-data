"""Ten-minute per-company collection, with durable schedules and isolated target failures."""

import os
import signal
import time
import uuid
from datetime import UTC, datetime, timedelta

from imhear_market_data.core.document_worker import failure_info
from imhear_market_data.documents.postgres import connect
from imhear_market_data.news.client import NewsClient, NewsError
from imhear_market_data.news.postgres import NewsStore
from imhear_market_data.news.schedule_store import ScheduleStore
from imhear_market_data.news.scheduler import WatchSettings, next_midnight, next_tick, retry_at
from imhear_market_data.news.worker import collect

FATAL_PROVIDER_ERRORS = {
    "http-400",
    "http-401",
    "http-403",
    "http-404",
    "http-405",
    "quota-retry-after-too-long",
}


def collect_due(state, store, client, settings, *, clock=lambda: datetime.now(UTC), emit):
    result = {
        "attempted": 0,
        "succeeded": 0,
        "failed": 0,
        "capped": 0,
        "changed": 0,
        "events": 0,
        "paused_until": None,
    }
    cycle_id = uuid.uuid4().hex
    for row in state.due(clock()):
        started = clock()
        state.started(row, started)
        result["attempted"] += 1
        try:
            saved = collect(
                client,
                store,
                row["symbol"],
                row["search_query"],
                started - timedelta(hours=settings.lookback_hours),
                max_pages=settings.max_pages,
            )
        except NewsError as error:
            if error.code in FATAL_PROVIDER_ERRORS:
                raise
            finished = clock()
            code, retryable = failure_info(error, NewsError)
            if code in {"local-daily-budget", "quota"}:
                until = (
                    next_midnight(finished)
                    if code == "local-daily-budget"
                    else finished
                    + timedelta(seconds=max(settings.interval, min(error.retry_after, 86400)))
                )
                state.failed(row, finished, code, until)
                result["failed"] += 1
                result["paused_until"] = until
                emit(
                    "failed",
                    cycleId=cycle_id,
                    symbol=row["symbol"],
                    code=code,
                    retryable=True,
                    outcome="collector-paused",
                    nextRunAt=until.isoformat(),
                )
                break
            due = retry_at(finished, row["failures"] + 1, settings) if retryable else None
            state.failed(row, finished, code, due)
            result["failed"] += 1
            emit(
                "failed",
                cycleId=cycle_id,
                symbol=row["symbol"],
                code=code,
                retryable=retryable,
                outcome="target-retry" if retryable else "target-paused",
                targetAttempt=row["failures"] + 1,
                nextRunAt=due.isoformat() if due else None,
            )
            continue
        except ValueError:
            state.failed(row, clock(), "INVALID_NEWS_DATA", None)
            result["failed"] += 1
            emit(
                "failed",
                cycleId=cycle_id,
                symbol=row["symbol"],
                code="INVALID_NEWS_DATA",
                retryable=False,
                outcome="target-paused",
                nextRunAt=None,
            )
            continue
        finished = clock()
        due = next_tick(started, finished, settings.interval)
        state.succeeded(row, finished, due, saved)
        result["changed"] += saved["changed"]
        result["events"] += saved["events"]
        result["capped" if saved["coverage"] == "capped" else "succeeded"] += 1
        emit(
            "completed",
            cycleId=cycle_id,
            **saved,
            outcome="capped" if saved["coverage"] == "capped" else "collected",
            nextRunAt=due.isoformat(),
            targetElapsedMs=round((finished - started).total_seconds() * 1000, 3),
        )
    return result


def _terminate(signum, frame):
    raise KeyboardInterrupt


def run_watch(
    args,
    targets,
    run,
    *,
    connect_factory=connect,
    sleep=time.sleep,
    clock=lambda: datetime.now(UTC),
):
    settings = WatchSettings(
        args.interval, args.lookback_hours, args.max_pages, args.daily_budget, args.max_retries
    )
    app_id = os.environ.get("NAVER_NEWS_CLIENT_ID", "")
    store = None
    requests = 0

    def reserve():
        nonlocal requests
        store.reserve_request(app_id, settings.daily_budget)
        requests += 1

    client = NewsClient(app_id, os.environ.get("NAVER_NEWS_CLIENT_SECRET", ""), reserve=reserve)
    reset_errors = args.reset_errors
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, _terminate)
    try:
        while True:
            db = state = None
            try:
                run.begin("connect")
                db = connect_factory()
                state = ScheduleStore(db, targets)
                if not state.acquire():
                    raise NewsError("collector-already-running")
                state.register(clock(), reset_errors=reset_errors)
                reset_errors = False
                store = NewsStore(db)
                while True:
                    run.begin("watch")
                    before = requests
                    stats = collect_due(state, store, client, settings, clock=clock, emit=run.emit)
                    if stats["attempted"]:
                        fields = {k: v for k, v in stats.items() if k != "paused_until"}
                        run.success(
                            **fields,
                            requestsReserved=requests - before,
                            outcome="partial" if stats["failed"] or stats["capped"] else "complete",
                        )
                    if args.once:
                        return 2 if stats["failed"] or stats["capped"] else 0
                    deadline = (
                        stats["paused_until"]
                        or state.next_due()
                        or clock() + timedelta(seconds=settings.interval)
                    )
                    run.emit("completed", outcome="waiting", nextRunAt=deadline.isoformat())
                    while clock() < deadline:
                        sleep(min(30, max(0.01, (deadline - clock()).total_seconds())))
                        # Detect a lost session lock before another provider request.
                        state.heartbeat()
            except Exception as error:
                delay = run.retry(error)
                if delay is None:
                    raise
            finally:
                if state is not None:
                    state.release()
                if db is not None:
                    db.close()
            sleep(delay)
    finally:
        signal.signal(signal.SIGTERM, previous)
        client.close()
