import io
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from zipfile import ZipFile

import pytest
from pydantic import ValidationError
from test_dart import client, document

from imhear_market_data.dart import postgres
from imhear_market_data.documents.postgres import connect
from imhear_market_data.rag.source import Article, clean, extract, split
from imhear_market_data.rag.store import article, filing, migrate, withdraw

RECEIPT = "20261207000001"


def archive(xml):
    stream = io.BytesIO()
    with ZipFile(stream, "w") as z:
        z.writestr(RECEIPT + ".xml", xml)
    return stream.getvalue()


def test_clean_offsets():
    text = clean("  가   나\r\n\n" + "다" * 1800 + "\u200b")
    parts = list(split(text))
    assert text.startswith("가 나\n")
    assert "".join(t for a, b, t in parts) == text
    assert all(text[a:b] == t and len(t) <= 800 for a, b, t in parts)
    with pytest.raises(ValueError):
        list(split(""))


def test_original():
    import httpx

    def respond(request):
        assert request.url.path == "/api/document.xml"
        assert request.url.params["rcept_no"] == RECEIPT
        return httpx.Response(200, content=archive("<DOC><BODY>사업<P>개요</P></BODY></DOC>"))

    assert extract(client(respond).original(RECEIPT), RECEIPT) == "사업\n개요"
    for xml in ("<!DOCTYPE x><BODY/>", "<DOCUMENT/>"):
        with pytest.raises(ValueError):
            extract(archive(xml), RECEIPT)


def sample(**changes):
    data = json.loads((Path(__file__).parents[1] / "config/rag.example.jsonl").read_text())
    return Article.model_validate_json(json.dumps(data | changes))


def test_source_boundary():
    assert sample().published_at is None
    for changes in [
        dict(url="https://news.naver.com/wiki/x"),
        dict(license="unknown"),
        dict(collected_at="2000-01-01T00:00:00Z"),
        dict(text="x", extra="bad"),
    ]:
        with pytest.raises(ValidationError):
            sample(**changes)


@pytest.fixture
def rag_db():
    if os.getenv("RAG_PG_TEST") != "1":
        pytest.skip("Requires isolated PostgreSQL")
    assert os.environ["DOCUMENT_PG_DATABASE"].endswith("_test")
    with connect() as db:
        db.execute("CREATE SCHEMA rag_test_" + str(db.info.backend_pid))
        schema = "rag_test_" + str(db.info.backend_pid)
        db.execute("SET search_path TO " + schema + ", public")
        db.commit()
        try:
            migrate(db)
            yield db
        finally:
            db.rollback()
            db.execute("DROP SCHEMA " + schema + " CASCADE")


def test_update_rollback_delete(rag_db):
    db = rag_db
    item = sample()
    assert article(db, item)
    assert not article(db, item)
    with pytest.raises(ValueError):
        article(db, sample(text="conflict"))
    with pytest.raises(ValueError):
        article(db, sample(version=2, text=" "))
    assert article(db, sample(version=2, text="가" * 1700))
    assert not article(db, item)
    assert withdraw(db, "wikinews:" + item.slug, 2)
    assert not article(db, sample(version=2, text="가" * 1700))
    assert not db.execute("SELECT * FROM rag_chunks").fetchall()
    assert len(db.execute("SELECT * FROM rag_outbox").fetchall()) == 3


def test_dart_pipeline(rag_db):
    db = rag_db
    postgres.migrate(db)
    postgres.DartStore(db).save_page([document()])

    class Source:
        def original(self, receipt):
            return archive("<DOC><BODY>테스트</BODY></DOC>")

    assert filing(db, Source(), RECEIPT)
    assert not filing(db, Source(), RECEIPT)
    row = db.execute("SELECT * FROM rag_documents").fetchone()
    assert row["published_at"] is None
    assert row["collected_at"] == datetime(2026, 12, 7, tzinfo=UTC)


def test_html_filing_with_void_tags():
    html = """<html><head><meta charset="UTF-8"><title>제외</title></head>
    <body><table><tr><td>현금배당</td><td>500원<br>보통주</td></tr></table>
    <script>제외</script><style>제외</style><p>이사회 &amp; 주주</p></body></html>"""
    assert extract(archive(html), RECEIPT) == "현금배당\n500원\n보통주\n이사회 & 주주"
    for markup in ("<html><head>제목</head></html>", "<html><body>미완료", "<html><body></body>"):
        with pytest.raises(ValueError):
            extract(archive(markup), RECEIPT)


def test_literal_ampersand_in_dart_xml_and_attribute():
    xml = '<DOC><BODY><P ENG="trading & planning">S&T &amp; <![CDATA[A&B]]></P></BODY></DOC>'
    assert extract(archive(xml), RECEIPT) == "S&T & A&B"
