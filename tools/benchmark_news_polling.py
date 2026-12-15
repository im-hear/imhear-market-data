"""Synthetic polling policy/replan benchmark; dedicated test DB only, no provider calls."""

import json
import os
import statistics
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from imhear_market_data.documents.postgres import connect
from imhear_market_data.news.polling import read_policy
from imhear_market_data.news.postgres import migrate
from imhear_market_data.news.schedule_store import ScheduleStore
from imhear_market_data.news.scheduler import next_tick

if not os.environ.get("DOCUMENT_PG_DATABASE", "").endswith("_test"):
    raise SystemExit("Dedicated *_test database required")

policy = read_policy()
anchor = datetime(2026, 12, 14, 1, 1, tzinfo=UTC)
instants = [anchor + timedelta(minutes=i) for i in range(10000)]


def measure(action):
    start = time.perf_counter()
    action()
    return (time.perf_counter() - start) * 1000


def stats(samples):
    return {"samplesMs": samples, "p50Ms": statistics.median(samples), "p95Ms": max(samples)}


def fixed():
    for instant in instants:
        next_tick(instant, instant, 600)


def configured():
    for instant in instants:
        policy.next_run(instant)


fixed()
configured()
before, after = [], []
for index in range(5):
    actions = [(fixed, before), (configured, after)]
    for action, samples in actions if index % 2 else reversed(actions):
        samples.append(measure(action))

db = connect()
migrate(db)
suffix = uuid.uuid4().hex
state = ScheduleStore(
    db, [{"symbol": f"{i:06}", "query": "polling-perf-" + suffix} for i in range(100)]
)
replan_samples = []
try:
    assert state.acquire()
    state.register(anchor)
    for row in state.due(anchor):
        state.started(row, anchor)
        state.succeeded(
            row,
            anchor,
            anchor + timedelta(seconds=600),
            {"coverage": "window", "observed": 0, "changed": 0, "events": 0},
        )
    for sample in range(6):
        with db.transaction():
            db.execute(
                "UPDATE naver_news_collection_state SET next_run_at=%s WHERE job_key=ANY(%s)",
                (anchor + timedelta(seconds=600), state.keys),
            )
        started = time.perf_counter()
        assert state.replan(policy, anchor + timedelta(seconds=1)) == 100
        elapsed = (time.perf_counter() - started) * 1000
        if sample:
            replan_samples.append(elapsed)
    result = {
        "observedAt": datetime.now(UTC).isoformat(),
        "input": "synthetic, no external API calls",
        "warmupBatches": 1,
        "sampleCount": 5,
        "policyCalculationsPerBatch": 10000,
        "fixedInterval": stats(before),
        "configuredPolicy": stats(after),
        "replan100Targets": stats(replan_samples),
        "budgetsMs": {"policy10000": 250, "replan100": 2000},
        "p95Method": "nearest rank; five samples = maximum, not a production SLA",
        "passed": max(after) < 250 and max(replan_samples) < 2000,
    }
    Path(sys.argv[1]).write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))
    if not result["passed"]:
        raise SystemExit(1)
finally:
    with db.transaction():
        db.execute("DELETE FROM naver_news_collection_state WHERE job_key=ANY(%s)", (state.keys,))
    state.release()
    db.close()
