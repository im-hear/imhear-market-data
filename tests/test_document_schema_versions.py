"""Real version-one upgrades retain checksums, data and normal worker budgets."""

import hashlib
import os
import sys
import uuid
from pathlib import Path

import pytest
from psycopg import OperationalError
from psycopg.errors import DuplicateSchema
from psycopg.types.json import Jsonb

from imhear_market_data.dart import postgres as dart
from imhear_market_data.documents.postgres import connect, migrate_schema
from imhear_market_data.news import postgres as news

pytestmark = pytest.mark.skipif(
    os.getenv("DOCUMENTS_PG_INTEGRATION") != "1", reason="Isolated PostgreSQL required"
)


def test_version_one_upgrades_to_json_and_checksums_are_versioned(tmp_path):
    assert os.environ.get("DOCUMENT_PG_DATABASE", "").endswith("_test")
    db = connect()
    schema = "version_upgrade_" + uuid.uuid4().hex
    owns_schema = False
    try:
        # An isolated schema models an existing v1 database without altering other fixtures.
        db.execute(f"CREATE SCHEMA {schema}")
        db.execute(f"SET search_path={schema}")
        db.commit()
        owns_schema = True
        checksums = {}
        for domain, module in (("dart", dart), ("news", news)):
            path = Path(module.__file__).with_name("postgres_schema.sql")
            migrate_schema(db, domain, path)
            checksums[domain] = hashlib.sha256(
                path.read_text(encoding="utf-8").encode()
            ).hexdigest()
        db.execute(
            "INSERT INTO dart_disclosures VALUES "
            "('20261207000001','00126380','005930','preserved',"
            "DATE '2026-12-07',%s,1,%s,now(),now())",
            ("a" * 64, Jsonb({"raw": "preserved"})),
        )
        db.execute(
            "INSERT INTO dart_outbox(event_id,partition_key,payload,created_at) "
            "VALUES ('preserved','00126380','{}',now())"
        )
        db.execute(
            "INSERT INTO naver_news_documents VALUES (%s,'https://example.test',%s,1,"
            "now(),now(),now(),%s)",
            ("a" * 64, "b" * 64, Jsonb({"legacy": ["preserved"]})),
        )
        db.execute(
            "INSERT INTO naver_news_search_snapshots VALUES (%s,'005930',%s,now(),%s)",
            ("a" * 64, "c" * 64, Jsonb({"raw": {"legacy": "preserved"}})),
        )
        db.commit()
        db.execute("SET statement_timeout='50ms'")
        db.commit()
        dart.migrate(db)
        news.migrate(db)
        assert db.execute("SHOW statement_timeout").fetchone()["statement_timeout"] == "50ms"
        db.execute("SET statement_timeout='15s'")
        assert db.execute("SELECT payload FROM dart_disclosures").fetchone()["payload"] == {
            "raw": "preserved"
        }
        assert db.execute("SELECT event_id FROM dart_outbox").fetchone()["event_id"] == "preserved"
        assert db.execute("SELECT payload FROM naver_news_documents").fetchone()["payload"] == {
            "legacy": ["preserved"]
        }
        assert db.execute("SELECT payload FROM naver_news_search_snapshots").fetchone()[
            "payload"
        ] == {"raw": {"legacy": "preserved"}}
        types = db.execute(
            "SELECT table_name,data_type FROM information_schema.columns "
            "WHERE table_schema=%s AND column_name='payload' "
            "AND table_name IN ('dart_disclosures','naver_news_documents',"
            "'naver_news_search_snapshots')",
            (schema,),
        ).fetchall()
        assert len(types) == 3
        assert all(row["data_type"] == "json" for row in types)
        versions = db.execute(
            "SELECT domain,version,checksum FROM document_schema ORDER BY domain,version"
        ).fetchall()
        assert [(r["domain"], r["version"]) for r in versions] == [
            ("dart", 1),
            ("dart", 2),
            ("news", 1),
            ("news", 2),
            ("news", 3),
            ("news", 4),
            ("news", 5),
        ]
        assert all(r["checksum"] == checksums[r["domain"]] for r in versions if r["version"] == 1)
        db.commit()
        dart.migrate(db)
        news.migrate(db)
        changed = tmp_path / "changed.sql"
        changed.write_text("SELECT 1;", encoding="utf-8")
        for version in (1, 2):
            with pytest.raises(ValueError, match="checksum"):
                migrate_schema(db, "dart", changed, version=version)
        assert db.execute("SELECT count(*) AS n FROM document_schema").fetchone()["n"] == 7
        db.rollback()
        # A deliberately slow schema migration must receive its own bounded budget.
        slow = tmp_path / "slow.sql"
        slow.write_text("SELECT pg_sleep(0.1);", encoding="utf-8")
        db.execute("SET statement_timeout='50ms'")
        db.commit()
        migrate_schema(db, "dart", slow, version=3)
        assert db.execute("SHOW statement_timeout").fetchone()["statement_timeout"] == "50ms"
        db.rollback()
    finally:
        try:
            db.rollback()
            # Cleanup belongs only to this invocation's successfully committed CREATE.
            if owns_schema:
                db.execute("SET statement_timeout='15s'")
                db.execute("SET search_path=public")
                db.execute(f"DROP SCHEMA {schema} CASCADE")
                db.commit()
        finally:
            db.close()


@pytest.mark.parametrize("failure_stage", ["create", "commit"])
def test_failed_schema_creation_does_not_drop_an_unowned_schema(
    monkeypatch, tmp_path, failure_stage
):
    class FailedCreateConnection:
        def __init__(self):
            self.statements = []
            self.closed = False

        def execute(self, statement, params=None):
            self.statements.append(statement)
            if failure_stage == "create" and str(statement).startswith("CREATE SCHEMA"):
                raise DuplicateSchema("synthetic schema already exists")

        def rollback(self):
            pass

        def commit(self):
            raise OperationalError("synthetic schema commit failure")

        def close(self):
            self.closed = True

    db = FailedCreateConnection()
    monkeypatch.setattr(sys.modules[__name__], "connect", lambda: db)
    with pytest.raises((DuplicateSchema, OperationalError)):
        test_version_one_upgrades_to_json_and_checksums_are_versioned(tmp_path)
    assert not any(str(statement).startswith("DROP SCHEMA") for statement in db.statements)
    assert db.closed
