import psycopg
import pytest

from imhear_market_data.core.document_worker import failure_info
from imhear_market_data.news.client import NewsError


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (psycopg.errors.InvalidPassword("private"), ("DB_ACCESS_DENIED", False)),
        (psycopg.errors.InsufficientPrivilege("private"), ("DB_ACCESS_DENIED", False)),
        (psycopg.errors.InvalidCatalogName("private"), ("DB_OPERATION_FAILED", False)),
        (psycopg.errors.UndefinedTable("private"), ("DB_OPERATION_FAILED", False)),
        (psycopg.errors.UniqueViolation("private"), ("DB_OPERATION_FAILED", False)),
        (psycopg.errors.DeadlockDetected("private"), ("DB_UNAVAILABLE", True)),
        (psycopg.errors.SerializationFailure("private"), ("DB_UNAVAILABLE", True)),
        (psycopg.errors.LockNotAvailable("private"), ("DB_UNAVAILABLE", True)),
        (psycopg.errors.AdminShutdown("private"), ("DB_UNAVAILABLE", True)),
        (psycopg.OperationalError("private connection"), ("DB_UNAVAILABLE", True)),
    ],
)
def test_postgresql_failure_classification_is_finite_and_credential_safe(error, expected):
    assert failure_info(error, NewsError) == expected


def test_document_connection_never_uses_mysql_credentials(monkeypatch):
    from imhear_market_data.documents import postgres

    monkeypatch.setenv("MYSQL_HOST", "must-not-be-used")
    monkeypatch.setenv("DOCUMENT_PG_HOST", "document-db")
    monkeypatch.setenv("DOCUMENT_PG_PASSWORD", "synthetic-password")
    monkeypatch.setenv("DOCUMENT_PG_PORT", "15432")
    monkeypatch.setenv("DOCUMENT_PG_DATABASE", "documents_test")
    captured = {}

    class Connection:
        isolation_level = None

    def connect(**kwargs):
        captured.update(kwargs)
        return Connection()

    monkeypatch.setattr(postgres.psycopg, "connect", connect)
    result = postgres.connect()
    assert captured["host"] == "document-db"
    assert captured["dbname"] == "documents_test"
    assert captured["port"] == 15432
    assert captured["autocommit"] is False
    assert "timezone=UTC" in captured["options"]
    assert result.isolation_level == psycopg.IsolationLevel.READ_COMMITTED


@pytest.mark.parametrize("port", ["bad", "0", "65536"])
def test_invalid_document_port_is_rejected_before_connect(monkeypatch, port):
    from imhear_market_data.documents.postgres import connect

    monkeypatch.setenv("DOCUMENT_PG_PASSWORD", "synthetic-password")
    monkeypatch.setenv("DOCUMENT_PG_PORT", port)
    with pytest.raises(ValueError, match="PostgreSQL port"):
        connect()


def test_document_password_must_be_explicit(monkeypatch):
    from imhear_market_data.documents.postgres import connect

    monkeypatch.delenv("DOCUMENT_PG_PASSWORD", raising=False)
    with pytest.raises(ValueError, match="password is required"):
        connect()
