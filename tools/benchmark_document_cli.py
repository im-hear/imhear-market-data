"""Measure CLI orchestration only using synthetic adapters, never external services."""

import importlib
import io
import json
import math
import statistics
import sys
import time
from contextlib import redirect_stdout
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

source, provider, revision, destination = sys.argv[1:]
sys.path.insert(0, str(Path(source).resolve() / "src"))
cli = importlib.import_module(f"imhear_market_data.{provider}.__main__")
broker = importlib.import_module("imhear_market_data.broker")


class DB:
    def close(self):
        pass


class Store:
    def __init__(self, db):
        pass

    def publish(self, sender):
        return 100


samples = []
for index in range(110):
    buffer = io.StringIO()
    with (
        patch.object(cli, "connect", DB),
        patch.object(cli, "DartStore" if provider == "dart" else "NewsStore", Store),
        patch.object(broker, "Sender", lambda _: object()),
        redirect_stdout(buffer),
    ):
        started = time.perf_counter()
        result = cli.main(["publish", "--once"])
        elapsed = (time.perf_counter() - started) * 1000
    assert result == 0 and json.loads(buffer.getvalue())["published"] == 100
    if index >= 10:
        samples.append(elapsed)

ordered = sorted(samples)
report = {
    "capturedAtUtc": datetime.now(UTC).isoformat(),
    "provider": provider,
    "revision": revision,
    "scenario": "publish-once-cli-synthetic-adapters",
    "warmup": 10,
    "sampleCount": len(samples),
    "samplesMs": samples,
    "p50Ms": statistics.median(samples),
    "p95Ms": ordered[math.ceil(0.95 * len(ordered)) - 1],
    "minMs": min(samples),
    "maxMs": max(samples),
    "proposedBudgetMs": 10,
    "notes": (
        "In-process CLI orchestration only; no interpreter startup, network, DB, Kafka "
        "or live ingestion throughput measured."
    ),
}
Path(destination).write_text(
    json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
)
print(json.dumps({key: value for key, value in report.items() if key != "samplesMs"}))
