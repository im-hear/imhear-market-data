"""Measure schedule DB overhead only; never call the provider or use a business database."""

import json
import os
import statistics
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from imhear_market_data.documents.postgres import connect
from imhear_market_data.news.postgres import migrate
from imhear_market_data.news.schedule_store import ScheduleStore

if not os.environ.get("DOCUMENT_PG_DATABASE", "").endswith("_test"):
    raise SystemExit("A dedicated *_test database is required")

db = connect()
migrate(db)
prefix = "schedule-benchmark-" + uuid.uuid4().hex
targets = [{"symbol": f"{i:06}", "query": f"{prefix}-{i}"} for i in range(100)]
state = ScheduleStore(db, targets)
now = datetime.now(UTC)
empty = {"coverage": "complete", "observed": 0, "changed": 0, "events": 0}
samples = []
try:
    if not state.acquire():
        raise SystemExit("Another collector holds the test database leader lock")
    state.register(now)
    for sample in range(6):
        start = time.perf_counter()
        due = state.due(now)
        assert len(due) == 100
        for row in due:
            state.started(row, now)
            state.succeeded(row, now, now + timedelta(seconds=600), empty)
        elapsed = (time.perf_counter() - start) * 1000
        if sample:
            samples.append(elapsed)
        now += timedelta(seconds=600)
    with db.transaction():
        version = db.execute("SELECT version() AS version").fetchone()["version"]
    result = {
        "scenario": "100 due targets, started/succeeded transactions, no HTTP",
        "observedAt": datetime.now(UTC).isoformat(),
        "databaseVersion": version,
        "warmupBatches": 1,
        "sampleCount": len(samples),
        "targetsPerBatch": 100,
        "samplesMs": samples,
        "p50Ms": statistics.median(samples),
        "p95Ms": max(samples),
        "p95Method": "nearest rank; five samples = maximum, not a production SLA",
        "budgetP95Ms": 2000,
        "passed": max(samples) < 2000,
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
