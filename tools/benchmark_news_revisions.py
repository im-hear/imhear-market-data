"""Synthetic, isolated MySQL/PostgreSQL replay; never calls news providers or Kafka."""

import argparse
import importlib
import json
import os
import statistics
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dotenv import dotenv_values

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("source", type=Path)
parser.add_argument("revision")
parser.add_argument("output", type=Path)
args = parser.parse_args()
project = Path(os.environ.get("DOCUMENTS_PROJECT_ROOT", args.source))
for key, value in dotenv_values(project / ".env.news.local").items():
    if key.startswith("MYSQL_") and value is not None:
        os.environ[key] = value
os.environ["MYSQL_DATABASE"] = "imhear_documents_test"
sys.path.insert(0, str(args.source.resolve() / "src"))

from imhear_market_data.news.client import Document  # noqa: E402

engine = os.getenv("DOCUMENTS_DB_ENGINE", "mysql")
if engine not in {"mysql", "postgres"}:
    raise ValueError("Unsupported benchmark engine")
if engine == "postgres":
    for key, value in dotenv_values(os.environ["DOCUMENT_PG_ENV_FILE"]).items():
        if key.startswith("DOCUMENT_PG_") and value is not None:
            os.environ[key] = value
    os.environ["DOCUMENT_PG_DATABASE"] = "imhear_documents_restore_test"
module = importlib.import_module(
    "imhear_market_data.news." + ("postgres" if engine == "postgres" else "storage")
)
NewsStore, migrate = module.NewsStore, module.migrate
connect = importlib.import_module(
    "imhear_market_data.documents.postgres"
    if engine == "postgres"
    else "imhear_market_data.storage"
).connect

db = connect()
migrate(db)
with db.cursor() as cur:
    cur.execute("SELECT VERSION() AS version")
    mysql_version = cur.fetchone()["version"]
db.commit()
store = NewsStore(db)
tables = [
    "naver_news_outbox",
    "naver_news_documents",
    "naver_news_symbols",
    "naver_news_search_snapshots",
    "naver_news_checkpoints",
    "naver_news_budget",
]


def clean():
    with db.cursor() as cur:
        for table in tables:
            cur.execute(f"DELETE FROM {table}")
    db.commit()


def documents(title, snippet, seconds):
    return [
        Document.parse(
            {
                "title": title,
                "description": snippet,
                "originallink": f"https://example.test/revisions/{index}",
                "link": f"https://example.test/revisions/{index}",
                "pubDate": "Thu, 10 Dec 2026 14:00:00 +0900",
            },
            datetime(2026, 12, 10, 5, tzinfo=UTC) + timedelta(seconds=seconds),
        )
        for index in range(100)
    ]


samples, mismatches = [], []
try:
    for sample in range(6):  # one warmup, five measured batches
        clean()
        store.save_page(documents("Initial", "Samsung snippet", 0), "005930", "Samsung")
        store.save_page(documents("Initial", "SK snippet", 1), "000660", "SK hynix")
        start = time.perf_counter()
        result = store.save_page(documents("Revised", "New SK snippet", 2), "000660", "SK hynix")
        elapsed = (time.perf_counter() - start) * 1000
        assert result == {"changed": 100, "events": 200}
        with db.cursor() as cur:
            cur.execute("SELECT payload FROM naver_news_outbox WHERE partition_key='005930'")
            events = [json.loads(row["payload"]) for row in cur.fetchall()]
        revised = [event for event in events if event["version"] == 2]
        assert len(revised) == 100
        wrong = sum(
            event["searchQuery"] != "Samsung" or event["summary"] != "Samsung snippet"
            for event in revised
        )
        if sample:
            samples.append(elapsed)
            mismatches.append(wrong)
    evidence = {
        "revision": args.revision,
        "environment": "Windows, Python 3.13, Docker " + engine + " " + mysql_version,
        "databaseEngine": engine,
        "input": "synthetic, 100 articles, two symbols, one query per symbol",
        "externalRequests": 0,
        "warmupBatches": 1,
        "sampleCount": 5,
        "concurrency": 1,
        "revisionBatchMs": {
            "samples": samples,
            "p50": statistics.median(samples),
            "p95": max(samples),
            "min": min(samples),
            "max": max(samples),
        },
        "misattributedSamsungEventsPerSample": mismatches,
        "proposedBudgetMs": 3000,
        "p95Method": "nearest-rank, 5 samples = maximum; not a production SLA",
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(
        json.dumps(
            {
                "revision": args.revision,
                "p95Ms": max(samples),
                "mismatches": mismatches,
            }
        )
    )
finally:
    clean()
    db.close()
