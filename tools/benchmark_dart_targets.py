"""Replay identical in-memory pages against immutable before/after worker sources."""

import hashlib
import json
import math
import statistics
import sys
import time
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

source, revision, mode, destination = sys.argv[1:]
sys.path.insert(0, str(Path(source).resolve() / "src"))

from imhear_market_data.dart.client import Page  # noqa: E402
from imhear_market_data.dart.worker import collect  # noqa: E402

profile = Path(__file__).resolve().parents[1] / "src/imhear_market_data/dart/kospi-majors.json"
targets = frozenset(row["stockCode"] for row in json.loads(profile.read_text(encoding="utf-8")))
assert len(targets) == 50
codes = sorted(targets) + [f"9{index:05d}" for index in range(50)]
documents = [SimpleNamespace(item=SimpleNamespace(stock_code=code)) for code in codes]


class Client:
    def page(self, day, number, corp_code, **kwargs):
        return Page(documents, 10)


class Store:
    def __init__(self):
        self.submitted = 0

    def save_page(self, docs):
        self.submitted += len(docs)
        return len(docs)

    def complete(self, *args, **kwargs):
        pass


samples = []
for index in range(110):
    store = Store()
    options = {"targets": targets} if mode == "filtered" else {}
    started = time.perf_counter()
    result = collect(Client(), store, date(2026, 12, 7), date(2026, 12, 7), **options)
    elapsed = (time.perf_counter() - started) * 1000
    assert result["pages"] == 10 and result["observed"] == 1000
    assert store.submitted == (500 if mode == "filtered" else 1000)
    if index >= 10:
        samples.append(elapsed)

report = {
    "capturedAtUtc": datetime.now(UTC).isoformat(),
    "revision": revision,
    "workerSha256": hashlib.sha256(
        (Path(source) / "src/imhear_market_data/dart/worker.py").read_bytes()
    ).hexdigest(),
    "mode": mode,
    "scenario": "10 pages x 100 synthetic documents; 50 selected / 50 excluded codes per page",
    "environment": "Windows Python 3.13; in-process source and sink; no API/MySQL/Kafka",
    "warmup": 10,
    "sampleCount": len(samples),
    "samplesMs": samples,
    "p50Ms": statistics.median(samples),
    "p95Ms": sorted(samples)[math.ceil(len(samples) * 0.95) - 1],
    "minMs": min(samples),
    "maxMs": max(samples),
    "submittedDocuments": store.submitted,
    "proposedBudgetMs": 10,
    "limitation": "Worker filtering/orchestration only; not ingestion throughput or production SLA",
}
Path(destination).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(json.dumps({key: value for key, value in report.items() if key != "samplesMs"}))
