"""Opt-in real PostgreSQL tests; never run against the application's source database."""

import json
import os
from dataclasses import replace
from datetime import timedelta

import pytest
from test_dart import DAY, document

from imhear_market_data.dart.postgres import DartStore, migrate
from imhear_market_data.documents.postgres import connect

pytestmark = pytest.mark.skipif(
    os.getenv("DOCUMENTS_PG_INTEGRATION") != "1", reason="Isolated PostgreSQL required"
)


@pytest.fixture
def db():
    if not os.environ.get("DOCUMENT_PG_DATABASE", "").endswith("_test"):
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
            cur.execute("SET lock_timeout='1s'")

        class Sender:
            def send(self, key, value):
                fresh = document(rcept_no="20261207000002")
                assert DartStore(other).save_page([fresh]) == 1

        assert store.publish(Sender()) == 1
        assert sum(row["published_at"] is None for row in rows(db, "dart_outbox")) == 1
    finally:
        other.close()


def test_date_only_disclosure_preserves_raw_and_utc_observation(db):
    from datetime import UTC, timedelta, timezone

    original = document()
    local = replace(
        original,
        collected_at=original.collected_at.astimezone(timezone(timedelta(hours=9))),
    )
    assert DartStore(db).save_page([local]) == 1
    saved = rows(db, "dart_disclosures")[0]
    assert saved["payload"] == local.raw
    assert saved["receipt_date"] == DAY
    assert saved["first_collected_at"] == original.collected_at
    assert saved["last_collected_at"].tzinfo == UTC
    event = json.loads(rows(db, "dart_outbox")[0]["payload"])
    assert event["publishedAt"] is None
    assert event["publishedDate"] == DAY.isoformat()
    assert event["timePrecision"] == "date"
    assert event["collectedAt"] == local.collected_at.isoformat()
    assert event["eventId"] == "dart:20261207000001:1"


def test_failed_second_document_rolls_back_entire_page(db):
    first = document()
    # Pydantic's trusted copy creates an invalid fixture to exercise a real DB failure.
    second = replace(
        document(rcept_no="20261207000002"),
        item=first.item.model_copy(update={"rcept_no": "20261207000002", "report_nm": "x" * 1001}),
    )
    from psycopg.errors import StringDataRightTruncation

    with pytest.raises(StringDataRightTruncation):
        DartStore(db).save_page([first, second])
    assert not rows(db, "dart_disclosures")
    assert not rows(db, "dart_outbox")


def test_existing_disclosure_is_locked_and_timeout_does_not_advance_revision(db):
    from psycopg.errors import LockNotAvailable

    first = document()
    DartStore(db).save_page([first])
    other = connect()
    try:
        with db.cursor() as cur:
            cur.execute("SELECT receipt_no FROM dart_disclosures FOR UPDATE")
        with other.cursor() as cur:
            cur.execute("SET lock_timeout='100ms'")
        other.commit()
        changed = replace(
            document(report_nm="정정"), collected_at=first.collected_at + timedelta(seconds=1)
        )
        with pytest.raises(LockNotAvailable):
            DartStore(other).save_page([changed])
        db.rollback()
        assert rows(db, "dart_disclosures")[0]["revision"] == 1
        assert len(rows(db, "dart_outbox")) == 1
        assert DartStore(other).save_page([changed]) == 1
        assert rows(db, "dart_disclosures")[0]["revision"] == 2
    finally:
        db.rollback()
        other.close()


def test_parallel_duplicate_pages_emit_one_revision_per_receipt(db):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    barrier = Barrier(2)
    first, second = document(), document(rcept_no="20261207000002")

    def save(documents):
        connection = connect()
        try:
            barrier.wait(timeout=5)
            return DartStore(connection).save_page(documents)
        finally:
            connection.close()

    db.commit()
    with ThreadPoolExecutor(max_workers=2) as pool:
        a = pool.submit(save, [first, second])
        b = pool.submit(save, [second, first])
        assert a.result(timeout=10) + b.result(timeout=10) == 2
    assert len(rows(db, "dart_disclosures")) == 2
    assert len(rows(db, "dart_outbox")) == 2
    assert {r["revision"] for r in rows(db, "dart_disclosures")} == {1}


def test_publisher_lock_preserves_revision_order_and_ack_before_marking(db):
    first = document()
    store = DartStore(db)
    store.save_page([first])
    store.save_page(
        [
            replace(
                document(report_nm="정정"), collected_at=first.collected_at + timedelta(seconds=1)
            )
        ]
    )
    other = connect()
    sent = []
    try:

        class Sender:
            def send(self, key, value):
                assert key == "00126380"
                assert isinstance(value, bytes)
                sent.append(json.loads(value)["version"])
                # Competing publisher cannot overtake this in-flight batch.
                assert DartStore(other).publish(self) == 0
                assert all(row["published_at"] is None for row in rows(other, "dart_outbox"))
                other.commit()

        assert store.publish(Sender()) == 2
        assert sent == [1, 2]
        assert all(row["published_at"] is not None for row in rows(db, "dart_outbox"))
    finally:
        other.close()


def test_corporation_master_updates_mapping_and_source_modified_date(db):
    store = DartStore(db)
    company = {"corp_code": "00126380", "stock_code": "", "name": "옛 이름", "modified": DAY}
    assert store.corporations([company]) == 1
    assert (
        store.corporations(
            [
                {
                    **company,
                    "stock_code": "005930",
                    "name": "삼성전자",
                    "modified": DAY + timedelta(days=1),
                }
            ]
        )
        == 1
    )
    record = rows(db, "dart_corporations")[0]
    assert record["stock_code"] == "005930"
    assert record["name"] == "삼성전자"
    assert record["modified_on"] == DAY + timedelta(days=1)
    assert record["collected_at"].utcoffset() == timedelta(0)


def test_applied_schema_checksum_mismatch_is_rejected(db):
    with db.cursor() as cur:
        cur.execute("SELECT checksum FROM document_schema WHERE domain='dart' AND version=1")
        checksum = cur.fetchone()["checksum"]
        cur.execute(
            "UPDATE document_schema SET checksum=%s WHERE domain='dart' AND version=1", ("0" * 64,)
        )
    db.commit()
    try:
        with pytest.raises(ValueError, match="checksum differs"):
            migrate(db)
        # Migration failure rolled back, leaving the connection reusable.
        assert DartStore(db).save_page([document()]) == 1
    finally:
        with db.cursor() as cur:
            cur.execute(
                "UPDATE document_schema SET checksum=%s WHERE domain='dart' AND version=1",
                (checksum,),
            )
        db.commit()


@pytest.mark.parametrize("payload", ["[]", "null", '"text"'])
def test_outbox_rejects_non_object_json(db, payload):
    from psycopg.errors import CheckViolation

    with pytest.raises(CheckViolation):
        with db.cursor() as cur:
            cur.execute(
                "INSERT INTO dart_outbox(event_id,partition_key,payload,created_at) "
                "VALUES ('bad','00126380',%s,now())",
                (payload,),
            )
    db.rollback()
    assert not rows(db, "dart_outbox")


def test_unknown_raw_nul_survives_save_and_publication(db):
    original = document(corp_name="before\x00after", extra={"nested": ["before\x00after"]})
    store = DartStore(db)
    assert store.save_page([original]) == 1
    assert rows(db, "dart_disclosures")[0]["payload"] == original.raw
    sent = []

    class Sender:
        def send(self, key, value):
            sent.append(json.loads(value))

    assert store.publish(Sender()) == 1
    assert sent[0]["raw"] == original.raw
