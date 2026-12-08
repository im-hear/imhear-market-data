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
