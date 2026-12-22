"""Opt-in real MySQL tests; never run against the application's source database."""

import json
import os
from dataclasses import replace
from datetime import timedelta

import pytest
from test_dart import DAY, document

from imhear_market_data.dart.storage import DartStore, migrate
from imhear_market_data.storage import connect

pytestmark = pytest.mark.skipif(
    os.getenv("DOCUMENTS_INTEGRATION") != "1", reason="Isolated MySQL required"
)


@pytest.fixture
def db():
    if not os.environ.get("MYSQL_DATABASE", "").endswith("_test"):
        pytest.fail("Document integration tests require a dedicated *_test database")
    connection = connect()
    migrate(connection)
    with connection.cursor() as cur:
        for table in ["dart_outbox", "dart_disclosures", "dart_checkpoints", "dart_corporations"]:
            cur.execute(f"DELETE FROM {table}")
    connection.commit()
    try:
        yield connection
    finally:
        with connection.cursor() as cur:
            for table in [
                "dart_outbox",
                "dart_disclosures",
                "dart_checkpoints",
                "dart_corporations",
            ]:
                cur.execute(f"DELETE FROM {table}")
        connection.commit()
        connection.close()


def rows(db, table):
    with db.cursor() as cur:
        cur.execute(f"SELECT * FROM {table}")
        return cur.fetchall()


def test_duplicates_changed_content_and_stale_observations(db):
    store = DartStore(db)
    first = document()
    assert store.save_page([first, first]) == 1
    assert (
        store.save_page([replace(first, collected_at=first.collected_at + timedelta(seconds=1))])
        == 0
    )
    changed = replace(
        document(report_nm="[기재정정]사업보고서"),
        collected_at=first.collected_at + timedelta(seconds=2),
    )
    assert store.save_page([changed]) == 1
    assert store.save_page([first]) == 0
    assert len(rows(db, "dart_disclosures")) == 1
    assert rows(db, "dart_disclosures")[0]["revision"] == 2
    events = rows(db, "dart_outbox")
    assert {json.loads(e["payload"])["version"] for e in events} == {1, 2}
    # Returning to earlier source content is still a new, ordered revision.
    assert (
        store.save_page([replace(first, collected_at=first.collected_at + timedelta(seconds=3))])
        == 1
    )
    assert rows(db, "dart_disclosures")[0]["revision"] == 3


def test_document_and_outbox_roll_back_together(db):
    class Cursor:
        def __init__(self, delegate):
            self.delegate = delegate

        def __enter__(self):
            self.delegate.__enter__()
            return self

        def __exit__(self, *args):
            return self.delegate.__exit__(*args)

        def __getattr__(self, name):
            return getattr(self.delegate, name)

        def execute(self, sql, params=None):
            if sql.startswith("INSERT INTO dart_outbox"):
                raise RuntimeError("Injected event write failure")
            return self.delegate.execute(sql, params)

    class Fault:
        def cursor(self):
            return Cursor(db.cursor())

        def __getattr__(self, name):
            return getattr(db, name)

    with pytest.raises(RuntimeError, match="Injected"):
        DartStore(Fault()).save_page([document()])
    assert not rows(db, "dart_disclosures")
    assert not rows(db, "dart_outbox")
    assert DartStore(db).save_page([document()]) == 1


def test_delivery_failure_replays_same_event_and_keeps_checkpoint_independent(db):
    store = DartStore(db)
    store.save_page([document()])
    store.complete(DAY, DAY, "00126380")
    delivered = []

    class Sender:
        fail = True

        def send(self, key, value):
            delivered.append((key, json.loads(value)["eventId"]))
            if self.fail:
                raise RuntimeError("Acknowledgement lost")

    sender = Sender()
    with pytest.raises(RuntimeError):
        store.publish(sender)
    assert rows(db, "dart_outbox")[0]["published_at"] is None
    assert len(rows(db, "dart_checkpoints")) == 1
    sender.fail = False
    assert store.publish(sender) == 1
    assert store.publish(sender) == 0
    assert delivered[0] == delivered[1]


def test_schema_and_corporations_are_idempotent(db):
    migrate(db)
    store = DartStore(db)
    company = {"corp_code": "00126380", "stock_code": "005930", "name": "삼성전자", "modified": DAY}
    assert store.corporations([company]) == 1
    store.corporations([company])
    assert len(rows(db, "dart_corporations")) == 1


def test_target_scopes_do_not_overwrite_legacy_or_other_target_checkpoints(db):
    store = DartStore(db)
    store.complete(DAY, DAY, "")
    store.complete(DAY, DAY, "", scope="kospi:" + "a" * 64)
    store.complete(DAY, DAY, "", scope="kospi:" + "b" * 64)
    store.complete(DAY, DAY, "", scope="kospi:all:all")
    store.complete(DAY, DAY + timedelta(days=1), "", scope="kospi:" + "a" * 64)
    records = {row["job_key"]: row for row in rows(db, "dart_checkpoints")}
    assert len(records) == 4
    assert records["dart:all"]["scanned_through"] == DAY
    assert records["dart:kospi:all:all"]["scanned_through"] == DAY
    assert records["dart:kospi:" + "a" * 64]["scanned_through"] == DAY + timedelta(days=1)
    assert records["dart:kospi:" + "b" * 64]["scanned_through"] == DAY


def test_pending_network_delivery_does_not_lock_new_ingestion(db):
    store = DartStore(db)
    store.save_page([document()])
    other = connect()
    try:
        with other.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout=1")

        class Sender:
            def send(self, key, value):
                fresh = document(rcept_no="20261207000002")
                assert DartStore(other).save_page([fresh]) == 1

        assert store.publish(Sender()) == 1
        assert sum(row["published_at"] is None for row in rows(db, "dart_outbox")) == 1
    finally:
        other.close()
