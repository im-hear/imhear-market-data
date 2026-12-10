"""Measure bounded target parsing with the unchanged validator and immutable baseline."""

import ast
import hashlib
import json
import math
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from imhear_market_data.news.__main__ import read_targets  # noqa: E402
from imhear_market_data.news.client import target  # noqa: E402

baseline = subprocess.check_output(
    ["git", "show", "c44654e:src/imhear_market_data/news/__main__.py"],
    cwd=ROOT,
)
node = next(
    n
    for n in ast.parse(baseline).body
    if isinstance(n, ast.FunctionDef) and n.name == "read_targets"
)
namespace = {"json": json, "target": target}
exec(
    compile(ast.Module(body=[node], type_ignores=[]), "immutable-before-read-targets", "exec"),
    namespace,
)
rows = json.loads((ROOT / "config/news-kospi-targets.json").read_text(encoding="utf-8"))
scenarios = {}
with tempfile.TemporaryDirectory() as directory:
    small = Path(directory) / "100.json"
    large = Path(directory) / "all.json"
    small.write_text(json.dumps(rows[:100], ensure_ascii=False), encoding="utf-8")
    large.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    for label, reader, path, expected in [
        ("before100", namespace["read_targets"], small, 100),
        ("after100", read_targets, small, 100),
        ("afterFullMarket", read_targets, large, len(rows)),
    ]:
        values = []
        for index in range(110):
            started = time.perf_counter()
            result = reader(path)
            elapsed = (time.perf_counter() - started) * 1000
            assert len(result) == expected
            if index >= 10:
                values.append(elapsed)
        scenarios[label] = {
            "companies": expected,
            "samplesMs": values,
            "p50Ms": statistics.median(values),
            "p95Ms": sorted(values)[math.ceil(0.95 * len(values)) - 1],
            "minMs": min(values),
            "maxMs": max(values),
        }
report = {
    "capturedAtUtc": datetime.now(UTC).isoformat(),
    "environment": "Windows Python 3.13; live backfill concurrently running; OS file cache warm",
    "baselineCommit": "c44654e",
    "baselineFileSha256": hashlib.sha256(baseline).hexdigest(),
    "afterFileSha256": hashlib.sha256(
        (ROOT / "src/imhear_market_data/news/__main__.py").read_bytes().replace(b"\r\n", b"\n")
    ).hexdigest(),
    "warmup": 10,
    "samples": 100,
    "proposedP95BudgetMs": 50,
    "scenarios": scenarios,
    "limitations": (
        "Only config reading and validation; no network, DB, Kafka or live ingestion throughput. "
        "Not a production SLA."
    ),
}
(ROOT / "docs/evidence/news-kospi-targets-performance.json").write_text(
    json.dumps(report, indent=2) + "\n",
    encoding="utf-8",
)
print(
    json.dumps(
        {
            name: {k: v for k, v in values.items() if k != "samplesMs"}
            for name, values in scenarios.items()
        }
    )
)
