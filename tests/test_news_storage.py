import json
import os
from dataclasses import replace
from datetime import timedelta

import pytest
from test_news import NOW, doc

from imhear_market_data.news.client import NewsError
from imhear_market_data.news.storage import NewsStore, migrate
from imhear_market_data.storage import connect

pytestmark = pytest.mark.skipif(
    os.getenv("DOCUMENTS_INTEGRATION") != "1", reason="Isolated MySQL required"
)


@pytest.fixture
def db():
    if not os.environ.get("MYSQL_DATABASE", "").endswith("_test"):
        pytest.fail("News tests require a dedicated *_test database")
    connection = connect()
    migrate(connection)
    tables = [
        "naver_news_outbox",
        "naver_news_documents",
        "naver_news_symbols",
        "naver_news_search_snapshots",
        "naver_news_checkpoints",
        "naver_news_budget",
    ]

    def clean():
        with connection.cursor() as cur:
            for table in tables:
                cur.execute(f"DELETE FROM {table}")
        connection.commit()

    clean()
    try:
        yield connection
    finally:
        clean()
        connection.close()


def rows(db, table):
    with db.cursor() as cur:
        cur.execute(f"SELECT * FROM {table}")
        return cur.fetchall()


def test_one_article_many_symbols_and_only_semantic_revisions(db):
    store = NewsStore(db)
    assert store.save_page([doc()], "005930", "삼성전자") == {"changed": 1, "events": 1}
    assert store.save_page([doc()], "005930", "삼성전자") == {"changed": 0, "events": 0}
    assert store.save_page([doc(title="삼성전자 &amp; <b>실적</b>")], "000660", "실적") == {
        "changed": 0,
        "events": 1,
    }
    assert len(rows(db, "naver_news_documents")) == 1
    assert len(rows(db, "naver_news_symbols")) == 2
    changed = replace(doc(title="수정된 제목"), collected_at=NOW + timedelta(seconds=2))
    assert store.save_page([changed], "005930", "삼성전자") == {"changed": 1, "events": 2}
    assert rows(db, "naver_news_documents")[0]["revision"] == 2
    assert store.save_page([doc()], "005930", "삼성전자")["changed"] == 0


def test_budget_survives_restarts_and_does_not_exceed_limit(db):
    NewsStore(db).reserve_request("test-app", 2)
    NewsStore(db).reserve_request("test-app", 2)
    with pytest.raises(NewsError, match="local-daily-budget"):
        NewsStore(db).reserve_request("test-app", 2)
    assert rows(db, "naver_news_budget")[0]["calls"] == 2


def test_concurrent_workers_share_one_request_budget(db):
    from concurrent.futures import ThreadPoolExecutor

    def reserve(_):
        other = connect()
        try:
            NewsStore(other).reserve_request("shared-app", 3)
            return True
        except NewsError:
            return False
        finally:
            other.close()

    with ThreadPoolExecutor(max_workers=5) as pool:
        assert sum(pool.map(reserve, range(5))) == 3
    assert rows(db, "naver_news_budget")[0]["calls"] == 3


def test_capped_scan_never_advances_completion_and_failed_delivery_replays_id(db):
    store = NewsStore(db)
    store.complete("005930", "삼성전자", NOW, NOW, "capped")
    assert rows(db, "naver_news_checkpoints")[0]["completed_at"] is None
    store.complete("005930", "삼성전자", NOW, NOW, "window")
    done = rows(db, "naver_news_checkpoints")[0]["completed_at"]
    store.complete("005930", "삼성전자", NOW, NOW, "capped")
    assert rows(db, "naver_news_checkpoints")[0]["completed_at"] == done
    store.save_page([doc()], "005930", "삼성전자")
    sent = []

    class Sender:
        fail = True

        def send(self, symbol, data):
            sent.append(json.loads(data)["eventId"])
            if self.fail:
                raise RuntimeError("Ack lost")

    sender = Sender()
    with pytest.raises(RuntimeError):
        store.publish(sender)
    assert rows(db, "naver_news_outbox")[0]["published_at"] is None
    sender.fail = False
    assert store.publish(sender) == 1
    assert sent[0] == sent[1]
    assert store.publish(sender) == 0


def test_symbol_write_failure_rolls_back_article_and_event(db):
    class Cursor:
        def __init__(self, wrapped):
            self.wrapped = wrapped

        def __enter__(self):
            self.wrapped.__enter__()
            return self

        def __exit__(self, *args):
            return self.wrapped.__exit__(*args)

        def __getattr__(self, name):
            return getattr(self.wrapped, name)

        def execute(self, sql, args=None):
            if sql.startswith("INSERT INTO naver_news_symbols"):
                raise RuntimeError("Association storage failed")
            return self.wrapped.execute(sql, args)

    class Failing:
        def cursor(self):
            return Cursor(db.cursor())

        def __getattr__(self, name):
            return getattr(db, name)

    with pytest.raises(RuntimeError):
        NewsStore(Failing()).save_page([doc()], "005930", "삼성전자")
    assert not rows(db, "naver_news_documents")
    assert not rows(db, "naver_news_outbox")


def test_pending_network_delivery_does_not_lock_new_ingestion(db):
    store = NewsStore(db)
    store.save_page([doc()], "005930", "삼성전자")
    other = connect()
    try:
        with other.cursor() as cur:
            cur.execute("SET SESSION innodb_lock_wait_timeout=1")

        class Sender:
            def send(self, symbol, data):
                fresh = doc(originallink="https://example.test/concurrent-news")
                assert NewsStore(other).save_page([fresh], "005930", "삼성전자")["changed"] == 1

        assert store.publish(Sender()) == 1
        assert sum(row["published_at"] is None for row in rows(db, "naver_news_outbox")) == 1
    finally:
        other.close()


def test_revision_keeps_each_symbols_query_and_snippet(db):
    store = NewsStore(db)
    first = doc(description="삼성전자 검색 설명")
    other = replace(
        doc(description="SK하이닉스 검색 설명"), collected_at=NOW + timedelta(seconds=1)
    )
    store.save_page([first], "005930", "삼성전자")
    store.save_page([other], "000660", "SK하이닉스")
    revised = replace(
        doc(title="수정된 공통 제목", description="수정 감지 검색 설명"),
        collected_at=NOW + timedelta(seconds=2),
    )
    assert store.save_page([revised], "000660", "SK하이닉스") == {"changed": 1, "events": 2}
    events = {
        row["partition_key"]: json.loads(row["payload"])
        for row in rows(db, "naver_news_outbox")
        if json.loads(row["payload"])["version"] == 2
    }
    samsung = events["005930"]
    assert samsung["searchQuery"] == "삼성전자"
    assert samsung["summary"] == "삼성전자 검색 설명"
    assert samsung["raw"]["description"] == "삼성전자 검색 설명"
    assert samsung["title"] == "수정된 공통 제목"
    assert samsung["collectedAt"] == (NOW + timedelta(seconds=2)).isoformat()
    assert samsung["searchSnapshotCollectedAt"] == NOW.isoformat()
    assert samsung["searchMatches"] == [
        {
            "searchQuery": "삼성전자",
            "summary": "삼성전자 검색 설명",
            "summaryType": "provider-search-snippet",
            "collectedAt": NOW.isoformat(),
            "contentHash": first.fingerprint,
        }
    ]
    assert samsung["searchMatches"][0]["contentHash"] != samsung["contentHash"]
    assert samsung["changeDetectedBy"] == {
        "symbol": "000660",
        "searchQuery": "SK하이닉스",
        "collectedAt": (NOW + timedelta(seconds=2)).isoformat(),
    }
    assert events["000660"]["searchQuery"] == "SK하이닉스"
    assert events["000660"]["summary"] == "수정 감지 검색 설명"
    assert events["000660"]["searchMatches"][0]["contentHash"] == events["000660"]["contentHash"]
    saved = json.loads(rows(db, "naver_news_documents")[0]["payload"])
    assert not {"searchQuery", "summary", "summaryType", "raw"} & saved.keys()
    assert store.save_page([revised], "000660", "SK하이닉스") == {"changed": 0, "events": 0}


def test_revision_includes_all_queries_only_for_the_partition_symbol(db):
    store = NewsStore(db)
    first = doc(description="기업명 검색 설명")
    store.save_page([first], "005930", "삼성전자")
    store.save_page(
        [replace(doc(description="반도체 검색 설명"), collected_at=NOW + timedelta(seconds=1))],
        "005930",
        "반도체",
    )
    store.save_page([doc(description="늦은 예전 설명")], "005930", "반도체")
    store.save_page([doc(description="다른 종목 설명")], "000660", "SK하이닉스")
    revised = replace(doc(title="새 공통 제목"), collected_at=NOW + timedelta(seconds=3))
    store.save_page([revised], "000660", "SK하이닉스")
    event = next(
        json.loads(row["payload"])
        for row in rows(db, "naver_news_outbox")
        if row["partition_key"] == "005930" and json.loads(row["payload"])["version"] == 2
    )
    assert {match["searchQuery"]: match["summary"] for match in event["searchMatches"]} == {
        "삼성전자": "기업명 검색 설명",
        "반도체": "반도체 검색 설명",
    }
    assert event["searchQuery"] == "반도체"
    assert event["summary"] == "반도체 검색 설명"


def test_late_new_symbol_uses_current_article_and_its_own_old_snapshot(db):
    store = NewsStore(db)
    store.save_page([doc()], "005930", "삼성전자")
    revised = replace(doc(title="최신 제목"), collected_at=NOW + timedelta(seconds=2))
    store.save_page([revised], "000660", "SK하이닉스")
    late = replace(
        doc(description="새 연결의 이전 검색 설명"), collected_at=NOW - timedelta(seconds=1)
    )
    assert store.save_page([late], "035420", "NAVER") == {"changed": 0, "events": 1}
    event = next(
        json.loads(row["payload"])
        for row in rows(db, "naver_news_outbox")
        if row["partition_key"] == "035420"
    )
    assert event["version"] == 2
    assert event["title"] == "최신 제목"
    assert event["searchQuery"] == "NAVER"
    assert event["summary"] == "새 연결의 이전 검색 설명"
    assert event["searchSnapshotCollectedAt"] == (NOW - timedelta(seconds=1)).isoformat()
    assert event["changeDetectedBy"]["symbol"] == "000660"
    assert event["changeDetectedBy"]["searchQuery"] == "SK하이닉스"
    assert event["searchMatches"][0]["contentHash"] != event["contentHash"]
    assert store.save_page([late], "035420", "NAVER") == {"changed": 0, "events": 0}


def test_legacy_article_query_is_not_assumed_to_be_the_symbols_query(db):
    store = NewsStore(db)
    original = doc(description="검색별 설명")
    store.save_page([original], "005930", "삼성전자")
    legacy = {**original.payload(), "searchQuery": "과거 수정 감지 검색"}
    with db.cursor() as cur:
        cur.execute("UPDATE naver_news_documents SET payload=%s", (json.dumps(legacy),))
    db.commit()
    late = replace(original, collected_at=NOW - timedelta(seconds=1))
    store.save_page([late], "000660", "SK하이닉스")
    event = json.loads(rows(db, "naver_news_outbox")[-1]["payload"])
    assert event["symbol"] == "000660"
    assert event["searchQuery"] == "SK하이닉스"
    assert event["changeDetectedBy"] is None
    assert event["title"] == original.content()["title"]


def test_missing_association_snapshot_rolls_back_revision_and_events(db):
    store = NewsStore(db)
    store.save_page([doc()], "005930", "삼성전자")
    with db.cursor() as cur:
        cur.execute("DELETE FROM naver_news_search_snapshots")
    db.commit()
    revised = replace(doc(title="수정된 제목"), collected_at=NOW + timedelta(seconds=1))
    with pytest.raises(ValueError, match="snapshot"):
        store.save_page([revised], "000660", "SK하이닉스")
    assert rows(db, "naver_news_documents")[0]["revision"] == 1
    assert len(rows(db, "naver_news_outbox")) == 1
    assert len(rows(db, "naver_news_symbols")) == 1


def test_revision_reads_associations_committed_after_an_earlier_article(db):
    first, second = sorted(
        [
            doc(originallink="https://example.test/first"),
            doc(originallink="https://example.test/second"),
        ],
        key=lambda value: value.identity,
    )
    NewsStore(db).save_page([second], "005930", "삼성전자")
    other = connect()
    try:

        class Cursor:
            def __init__(self, wrapped):
                self.wrapped = wrapped
                self.interleaved = False

            def __enter__(self):
                self.wrapped.__enter__()
                return self

            def __exit__(self, *args):
                return self.wrapped.__exit__(*args)

            def __getattr__(self, name):
                return getattr(self.wrapped, name)

            def execute(self, sql, args=None):
                if (
                    not self.interleaved
                    and sql.startswith("INSERT INTO naver_news_documents")
                    and args[0] == second.identity
                ):
                    self.interleaved = True
                    concurrent = replace(
                        second,
                        raw={**second.raw, "description": "다른 연결의 검색 설명"},
                        collected_at=NOW + timedelta(seconds=1),
                    )
                    NewsStore(other).save_page([concurrent], "000660", "SK하이닉스")
                return self.wrapped.execute(sql, args)

        class Interleaved:
            def cursor(self):
                return Cursor(db.cursor())

            def __getattr__(self, name):
                return getattr(db, name)

        revised = replace(
            second,
            raw={**second.raw, "title": "동시 수정 제목"},
            collected_at=NOW + timedelta(seconds=3),
        )
        result = NewsStore(Interleaved()).save_page([first, revised], "005930", "삼성전자")
        assert result == {"changed": 2, "events": 3}
        events = [
            json.loads(row["payload"])
            for row in rows(db, "naver_news_outbox")
            if row["partition_key"] == "000660" and json.loads(row["payload"])["version"] == 2
        ]
        assert len(events) == 1
        assert events[0]["searchQuery"] == "SK하이닉스"
        assert events[0]["summary"] == "다른 연결의 검색 설명"
    finally:
        other.close()


def test_store_rejects_an_already_active_transaction(db):
    with db.cursor() as cur:
        cur.execute("SELECT * FROM naver_news_documents")
        cur.fetchall()
    with pytest.raises(ValueError, match="idle, dedicated"):
        NewsStore(db)
    db.rollback()
    assert NewsStore(db).save_page([doc()], "005930", "Samsung")["changed"] == 1
