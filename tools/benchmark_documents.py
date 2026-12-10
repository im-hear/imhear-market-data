"""Local replay only. Compare immutable Git sources using a dedicated *_test database."""

import importlib
import json
import os
import statistics
import sys
import time
import tracemalloc
from datetime import UTC, datetime
from pathlib import Path

from dotenv import dotenv_values

source, provider, revision, output = sys.argv[1:]
project = Path(os.environ.get("DOCUMENTS_PROJECT_ROOT", Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(source) / "src"))
for key, value in dotenv_values(
    project / (".env.dart.local" if provider == "dart" else ".env.news.local")
).items():
    if key.startswith("MYSQL_") and value is not None:
        os.environ[key] = value
os.environ["MYSQL_DATABASE"] = "imhear_documents_test"
assert os.environ["MYSQL_DATABASE"].endswith("_test")


engine = os.getenv("DOCUMENTS_DB_ENGINE", "mysql")
if engine not in {"mysql", "postgres"}:
    raise ValueError("Unsupported benchmark engine")
if engine == "postgres":
    for key, value in dotenv_values(os.environ["DOCUMENT_PG_ENV_FILE"]).items():
        if key.startswith("DOCUMENT_PG_") and value is not None:
            os.environ[key] = value
    os.environ["DOCUMENT_PG_DATABASE"] = "imhear_documents_restore_test"
module = importlib.import_module(
    "imhear_market_data." + provider + (".postgres" if engine == "postgres" else ".storage")
)
Store = getattr(module, "DartStore" if provider == "dart" else "NewsStore")
migrate = module.migrate
connect = importlib.import_module(
    "imhear_market_data.documents.postgres"
    if engine == "postgres"
    else "imhear_market_data.storage"
).connect

now = datetime(2026, 12, 8, tzinfo=UTC)
if provider == "dart":
    from imhear_market_data.dart.client import Disclosure, Document

    tables = ["dart_outbox", "dart_disclosures", "dart_checkpoints", "dart_corporations"]

    def document(index):
        row = {
            "rcept_no": f"20261207{index:06d}",
            "corp_code": "00126380",
            "stock_code": "005930",
            "corp_name": "synthetic-performance",
            "report_nm": "합성 공시 " + "x" * 100,
            "rcept_dt": "20261207",
        }
        return Document(Disclosure.model_validate(row), row, now)

    def save(store, documents):
        return store.save_page(documents)
else:
    from imhear_market_data.news.client import Document

    tables = [
        "naver_news_outbox",
        "naver_news_documents",
        "naver_news_symbols",
        "naver_news_search_snapshots",
        "naver_news_checkpoints",
        "naver_news_budget",
    ]

    def document(index):
        row = {
            "title": "합성 기사",
            "description": "x" * 100,
            "originallink": f"https://example.test/performance/{index}",
            "link": f"https://example.test/performance/{index}",
            "pubDate": "Tue, 08 Dec 2026 09:00:00 +0900",
        }
        return Document.parse(row, now)

    def save(store, documents):
        return store.save_page(documents, "005930", "performance-fixture")["changed"]


def stats(values):
    ordered = sorted(values)
    return {
        "samples": values,
        "p50": statistics.median(values),
        "p95": ordered[-1],
        "min": min(values),
        "max": max(values),
    }


db = connect()
migrate(db)


def clean():
    with db.cursor() as cursor:
        for table in tables:
            cursor.execute(f"DELETE FROM {table}")
    db.commit()


try:
    clean()
    with db.cursor() as cursor:
        cursor.execute("SELECT VERSION() AS version")
        mysql_version = cursor.fetchone()["version"]
    db.commit()
    store = Store(db)
    save(store, [document(i) for i in range(100)])  # one warm-up batch
    insert, duplicate = [], []
    tracemalloc.start()
    for sample in range(5):
        batch = [document(i + (sample + 1) * 100) for i in range(100)]
        start = time.perf_counter()
        assert save(store, batch) == 100
        insert.append((time.perf_counter() - start) * 1000)
        start = time.perf_counter()
        assert save(store, batch) == 0
        duplicate.append((time.perf_counter() - start) * 1000)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    blocked, delivery_times = [], []
    for _ in range(5):
        clean()
        save(store, [document(900)])
        other = connect()
        try:
            with other.cursor() as cursor:
                cursor.execute(
                    "SET lock_timeout='1s'"
                    if engine == "postgres"
                    else "SET SESSION innodb_lock_wait_timeout=1"
                )
            other.commit()

            class Sender:
                def __init__(self, connection):
                    self.connection = connection

                def send(self, key, value):
                    start = time.perf_counter()
                    try:
                        save(Store(self.connection), [document(901)])
                        blocked.append(False)
                    except Exception as error:
                        if getattr(error, "sqlstate", None) != "55P03" and (
                            not getattr(error, "args", None) or error.args[0] != 1205
                        ):
                            raise
                        blocked.append(True)
                    finally:
                        delivery_times.append((time.perf_counter() - start) * 1000)

            assert store.publish(Sender(other)) == 1
        finally:
            other.close()
    result = {
        "provider": provider,
        "revision": revision,
        "environment": "Windows + Docker " + engine + " " + mysql_version,
        "databaseEngine": engine,
        "input": "synthetic, no external requests",
        "concurrency": 2,
        "warmupBatches": 1,
        "documentsPerBatch": 100,
        "sampleCount": 5,
        "batchInsertMs": stats(insert),
        "batchReplayMs": stats(duplicate),
        "pythonAllocatedPeakBytes": peak,
        "storageDuringDeliveryMs": stats(delivery_times),
        "blockedStorageAttempts": sum(blocked),
        "targets": {"sourceWritesDuringDelivery": "5/5 succeed within the 1-second lock budget"},
        "p95Method": "nearest-rank, 5 samples = maximum; not a production SLA",
    }
    Path(output).parent.mkdir(parents=True, exist_ok=True)
    Path(output).write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(
        json.dumps(
            {
                "provider": provider,
                "revision": revision,
                "blocked": sum(blocked),
                "batchP95Ms": result["batchInsertMs"]["p95"],
                "duringDeliveryP95Ms": result["storageDuringDeliveryMs"]["p95"],
            }
        )
    )
finally:
    clean()
    db.close()
