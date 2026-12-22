"""Ten-minute collection with durable schedules, provider cooldowns and visible gaps."""

import os
import signal
import time
import uuid
from datetime import UTC, datetime, timedelta

from imhear_market_data.core.document_worker import failure_info
from imhear_market_data.documents.postgres import connect
from imhear_market_data.news.client import NewsClient, NewsError
from imhear_market_data.news.polling import DEFAULT_CONFIG, read_policy
from imhear_market_data.news.postgres import NewsStore
from imhear_market_data.news.schedule_store import ScheduleStore
from imhear_market_data.news.scheduler import WatchSettings, next_midnight, retry_at
from imhear_market_data.news.worker import collect

FATAL_PROVIDER_ERRORS = {"http-400", "http-401", "http-403", "http-404", "http-405"}


def collect_due(state, store, client, settings, *, clock=lambda: datetime.now(UTC), emit):
    result = {
        "attempted": 0,
        "succeeded": 0,
        "failed": 0,
        "capped": 0,
        "gaps": 0,
        "changed": 0,
        "events": 0,
        "paused_until": None,
    }
    result["paused_until"] = state.cooldown(clock())
    if result["paused_until"]:
        return result
    cycle_id = uuid.uuid4().hex
    for row in state.due(clock()):
        started = clock()
        since = started - timedelta(hours=settings.lookback_hours)
        state.started(row, started, window_start=since)
        result["attempted"] += 1
        try:
            saved = collect(
                client,
                store,
                row["symbol"],
                row["search_query"],
                since,
                max_pages=settings.max_pages,
            )
        except NewsError as error:
            if error.code in FATAL_PROVIDER_ERRORS:
                raise
            finished = clock()
            code, retryable = failure_info(error, NewsError)
            server_error = code.startswith("http-5")
            if code in {"local-daily-budget", "quota", "quota-retry-after-too-long"} or (
                server_error and error.retry_after > 86400
            ):
                blocked = code == "quota-retry-after-too-long" or error.retry_after > 86400
                until = (
                    max(finished, error.reset_at or next_midnight(finished))
                    if code == "local-daily-budget"
                    else finished
                    + timedelta(
                        seconds=max(settings.interval_at(finished), min(error.retry_after, 86400))
                    )
                )
                # Unknown/excessive provider waits require explicit operator recovery.
                state.pause(None if blocked else until, code)
                state.failed(row, finished, code, None if blocked else until)
                result["failed"] += 1
                result["paused_until"] = until
                emit(
                    "failed",
                    cycleId=cycle_id,
                    symbol=row["symbol"],
                    code=code,
                    retryable=not blocked,
                    outcome="collector-blocked" if blocked else "collector-paused",
                    nextRunAt=None if blocked else until.isoformat(),
                )
                break
            # The adapter's inline retry bound is distinct from scheduler recoverability.
            retryable = retryable or server_error
            due = retry_at(finished, row["failures"] + 1, settings) if retryable else None
            if due is not None:
                due = max(due, finished + timedelta(seconds=min(error.retry_after, 86400)))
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
        due = settings.next_run(started, finished)
        status = state.succeeded(row, finished, due, saved, window_end=started)
        gap = status["gap_start"] is not None
        result["changed"] += saved["changed"]
        result["events"] += saved["events"]
        result["gaps"] += int(gap)
        result["capped" if saved["coverage"] == "capped" else "succeeded"] += 1
        emit(
            "completed",
            cycleId=cycle_id,
            **{**saved, "coverage": status["coverage"]},
            outcome="capped" if saved["coverage"] == "capped" else "gap" if gap else "collected",
            gapStart=status["gap_start"].isoformat() if gap else None,
            gapEnd=status["gap_end"].isoformat() if gap else None,
            nextRunAt=due.isoformat(),
            intervalSeconds=settings.interval_at(started),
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
    fixed = args.interval
    policy = (
        read_policy(getattr(args, "schedule", None) or DEFAULT_CONFIG) if fixed is None else None
    )
    settings = WatchSettings(
        600 if fixed is None else fixed,
        args.lookback_hours,
        args.max_pages,
        args.daily_budget,
        args.max_retries,
        policy=policy,
    )
    app_id = os.environ.get("NAVER_NEWS_CLIENT_ID", "")
    store = state = None
    requests = 0

    def reserve():
        nonlocal requests
        store.reserve_request(app_id, settings.daily_budget)
        requests += 1

    client = NewsClient(
        app_id,
        os.environ.get("NAVER_NEWS_CLIENT_SECRET", ""),
        reserve=reserve,
        before_request=lambda: state.heartbeat(),
    )
    reset_errors = args.reset_errors
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, _terminate)
    try:
        while True:
            db = state = None
            try:
                run.begin("connect")
                db = connect_factory()
                state = ScheduleStore(db, targets, app_id=app_id)
                if not state.acquire():
                    raise NewsError("collector-already-running")
                state.register(clock(), reset_errors=reset_errors)
                reset_errors = False
                if policy:
                    replanned = state.replan(policy, clock())
                    period = policy.period_at(clock())
                    run.emit(
                        "completed",
                        outcome="schedule-configured",
                        calendar="XKRX",
                        intervalSeconds=period.seconds,
                        pollingPeriod=period.name,
                        tradingDay=period.trading_day,
                        rescheduledTargets=replanned,
                    )
                store = NewsStore(db)
                while True:
                    run.begin("watch")
                    before = requests
                    stats = collect_due(state, store, client, settings, clock=clock, emit=run.emit)
                    partial = bool(stats["failed"] or stats["capped"] or stats.get("gaps"))
                    if stats["attempted"]:
                        fields = {k: v for k, v in stats.items() if k != "paused_until"}
                        run.success(
                            **fields,
                            requestsReserved=requests - before,
                            outcome="partial" if partial else "complete",
                        )
                    if args.once:
                        return 2 if partial or stats["paused_until"] else 0
                    deadline = (
                        stats["paused_until"]
                        or state.next_due()
                        or (clock() + timedelta(seconds=settings.interval_at(clock())))
                    )
                    run.emit("completed", outcome="waiting", nextRunAt=deadline.isoformat())
                    while clock() < deadline:
                        sleep(min(30, max(0.01, (deadline - clock()).total_seconds())))
                        state.heartbeat()
                        run.reset_retries()
            except Exception as error:
                delay = run.retry(error)
                if delay is None:
                    raise
            finally:
                # Closing the dedicated session also releases its advisory lock;
                # a failing explicit unlock must not suppress close or reconnection.
                if db is not None:
                    db.close()
            sleep(delay)
    finally:
        signal.signal(signal.SIGTERM, previous)
        client.close()
