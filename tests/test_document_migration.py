"""Cross-engine copy tests use disposable *_test databases only."""

import os
from dataclasses import replace
from datetime import UTC, datetime

import psycopg
import pytest
from test_dart import document
from test_news import doc

from imhear_market_data.dart.storage import DartStore
from imhear_market_data.dart.storage import migrate as dart_migrate
from imhear_market_data.documents.migrate import (
    TABLES,
    copy_database,
    restore_backup,
    verify_manifest,
)
from imhear_market_data.documents.postgres import connect as pg_connect
from imhear_market_data.news.storage import NewsStore
from imhear_market_data.news.storage import migrate as news_migrate
from imhear_market_data.storage import connect as mysql_connect

pytestmark = pytest.mark.skipif(
    os.getenv("DOCUMENTS_COPY_INTEGRATION") != "1", reason="Isolated MySQL and PostgreSQL required"
)


@pytest.fixture
def databases():
    if not all(
        os.environ.get(k, "").endswith("_test") for k in ("MYSQL_DATABASE", "DOCUMENT_PG_DATABASE")
    ):
        pytest.fail("Copy tests require dedicated *_test databases")
    source, target = mysql_connect(), pg_connect()
    dart_migrate(source)
    news_migrate(source)
    from imhear_market_data.dart.postgres import migrate as pg_dart
    from imhear_market_data.news.postgres import migrate as pg_news

    pg_dart(target)
    pg_news(target)

    def clean():
        for db in (source, target):
            db.rollback()
            with db.cursor() as cur:
                for spec in TABLES:
                    cur.execute(f"DELETE FROM {spec.name}")
            db.commit()

    clean()
    try:
        yield source, target
    finally:
        with source.cursor() as cur:
            cur.execute("UNLOCK TABLES")
        clean()
        source.close()
        target.close()


def seed(source, *, with_nul=True):
    extra = {"nested": ["before\x00after"]} if with_nul else {}
    DartStore(source).save_page([document(extra=extra)])
    n = doc(extra=extra)
    NewsStore(source).save_page([n], "005930", "sample-a")
    NewsStore(source).save_page([n], "000660", "sample-b")
    NewsStore(source).save_page(
        [
            replace(
                doc(title="revision", extra=extra), collected_at=n.collected_at.replace(year=2027)
            )
        ],
        "000660",
        "sample-b",
    )
    with source.cursor() as cur:
        cur.execute(
            (
                "UPDATE naver_news_outbox SET published_at=%s WHERE id=(SELECT m FROM "
                "(SELECT MIN(id) m FROM naver_news_outbox) t)"
            ),
            (datetime(2026, 12, 10),),
        )
        cur.execute("ALTER TABLE dart_outbox AUTO_INCREMENT=9000")
    source.commit()


def test_copy_preserves_all_content_statuses_json_times_and_next_identity(databases, tmp_path):
    source, target = databases
    seed(source)
    manifest = copy_database(source, target, tmp_path / "backup", batch_size=2)
    assert len(manifest["tables"]) == 10
    assert manifest["tables"]["naver_news_documents"]["rows"] == 1
    assert manifest["tables"]["naver_news_symbols"]["rows"] == 2
    assert manifest["tables"]["naver_news_outbox"]["pending"] == 3
    assert verify_manifest(target, tmp_path / "backup") == manifest["tables"]
    with target.cursor() as cur:
        cur.execute("SELECT first_collected_at,payload FROM naver_news_documents")
        row = cur.fetchone()
        assert row["first_collected_at"].tzinfo == UTC
        assert isinstance(row["payload"], dict)
        cur.execute("SELECT payload FROM dart_disclosures")
        assert cur.fetchone()["payload"] == document(extra={"nested": ["before\x00after"]}).raw
        cur.execute("SELECT payload FROM naver_news_search_snapshots")
        assert all(
            row["payload"]["raw"]["extra"] == {"nested": ["before\x00after"]}
            for row in cur.fetchall()
        )
        cur.execute(
            "INSERT INTO dart_outbox(event_id,partition_key,payload,created_at) VALUES "
            "('next','00126380','{}',now()) RETURNING id"
        )
        assert cur.fetchone()["id"] >= 9000
    target.rollback()


def test_refuses_nonempty_target_without_overwriting(databases, tmp_path):
    source, target = databases
    seed(source)
    copy_database(source, target, tmp_path / "first")
    with pytest.raises(ValueError, match="empty"):
        copy_database(source, target, tmp_path / "second")
    assert verify_manifest(target, tmp_path / "first")


def test_copy_failure_leaves_target_empty_and_backup_restores(databases, tmp_path):
    source, target = databases
    seed(source)
    with target.cursor() as cur:
        cur.execute(
            "ALTER TABLE naver_news_documents ADD CONSTRAINT reject_fixture CHECK (revision < 0)"
        )
    target.commit()
    try:
        with pytest.raises(psycopg.errors.CheckViolation):
            copy_database(source, target, tmp_path / "backup")
        with target.cursor() as cur:
            cur.execute("SELECT count(*) AS n FROM dart_disclosures")
            assert cur.fetchone()["n"] == 0
        target.rollback()
    finally:
        with target.cursor() as cur:
            cur.execute("ALTER TABLE naver_news_documents DROP CONSTRAINT reject_fixture")
        target.commit()
    manifest = restore_backup(target, tmp_path / "backup")
    assert verify_manifest(target, tmp_path / "backup") == manifest["tables"]


def test_tampered_backup_rejected_before_target_writes(databases, tmp_path):
    source, target = databases
    seed(source)
    copy_database(source, target, tmp_path / "backup")
    for spec in TABLES:
        target.execute(f"DELETE FROM {spec.name}")
    target.commit()
    path = tmp_path / "backup" / "dart_disclosures.jsonl.gz"
    path.write_bytes(path.read_bytes() + b"tampered")
    with pytest.raises(ValueError, match="checksum"):
        restore_backup(target, tmp_path / "backup")
    assert target.execute("SELECT count(*) AS n FROM dart_disclosures").fetchone()["n"] == 0
    target.rollback()


def test_verify_detects_changed_payload(databases, tmp_path):
    source, target = databases
    seed(source)
    copy_database(source, target, tmp_path / "backup")
    target.execute("UPDATE dart_outbox SET payload='{\"changed\":true}'")
    target.commit()
    with pytest.raises(ValueError, match="differs"):
        verify_manifest(target, tmp_path / "backup")


def test_verify_rejects_rewound_identity(databases, tmp_path):
    source, target = databases
    seed(source)
    copy_database(source, target, tmp_path / "backup")
    target.execute("SELECT setval(pg_get_serial_sequence('dart_outbox','id'),1,false)")
    target.commit()
    with pytest.raises(ValueError, match="identity"):
        verify_manifest(target, tmp_path / "backup")


def test_bulk_timeout_is_scoped_and_does_not_relax_worker_timeout(databases, tmp_path):
    source, target = databases
    seed(source)
    copy_database(source, target, tmp_path / "backup")
    for spec in TABLES:
        target.execute(f"DELETE FROM {spec.name}")
    target.execute(
        "CREATE FUNCTION delay_copy() RETURNS trigger LANGUAGE plpgsql AS $$ "
        "BEGIN PERFORM pg_sleep(0.1); RETURN NEW; END $$"
    )
    target.execute(
        "CREATE TRIGGER delay_copy BEFORE INSERT ON dart_disclosures "
        "FOR EACH ROW EXECUTE FUNCTION delay_copy()"
    )
    target.execute("SET statement_timeout='50ms'")
    target.commit()
    try:
        restore_backup(target, tmp_path / "backup")
        assert target.execute("SHOW statement_timeout").fetchone()["statement_timeout"] == "50ms"
        target.rollback()
    finally:
        target.execute("SET statement_timeout='15s'")
        target.execute("DROP TRIGGER delay_copy ON dart_disclosures")
        target.execute("DROP FUNCTION delay_copy()")
        target.commit()


def test_verify_rejects_advanced_identity_after_rolled_back_insert(databases, tmp_path):
    source, target = databases
    seed(source, with_nul=False)
    copy_database(source, target, tmp_path / "backup")
    target.execute(
        "INSERT INTO dart_outbox(event_id,partition_key,payload,created_at) "
        "VALUES ('rolled-back','00126380','{}',now())"
    )
    target.rollback()
    with pytest.raises(ValueError, match="identity"):
        verify_manifest(target, tmp_path / "backup")
