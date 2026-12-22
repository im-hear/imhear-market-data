"""Exercise each available document CLI without contacting MySQL or Kafka."""

import importlib
import json
from pathlib import Path

import psycopg
import pytest
from pymysql import OperationalError

PROVIDERS = [
    name
    for name in ("dart", "news")
    if (
        Path(__file__).resolve().parents[1] / "src/imhear_market_data" / name / "__main__.py"
    ).is_file()
]


@pytest.fixture(params=PROVIDERS)
def cli(request, monkeypatch):
    from imhear_market_data import broker

    module = importlib.import_module(f"imhear_market_data.{request.param}.__main__")
    monkeypatch.setattr(broker, "Sender", lambda _: object())
    sleeps = []

    def sleep(delay):
        sleeps.append(delay)
        if len(sleeps) > 6:
            raise AssertionError("Unbounded retry detected")

    monkeypatch.setattr(module.time, "sleep", sleep)
    return module, request.param, sleeps


@pytest.mark.parametrize("db_code", [1044, 1045, 1049, 1142])
def test_permanent_database_errors_exit_without_retry(cli, monkeypatch, capsys, db_code):
    module, provider, sleeps = cli
    attempts = []

    def connect():
        attempts.append(1)
        raise OperationalError(db_code, "private-password-in-provider-error")

    monkeypatch.setattr(module, "connect", connect)
    assert module.main(["publish"]) == 2
    assert len(attempts) == 1
    assert not sleeps
    output = capsys.readouterr()
    assert "private-password" not in output.err + output.out


def test_transient_database_failures_have_finite_retry_budget(cli, monkeypatch, capsys):
    module, provider, sleeps = cli
    attempts = []

    def connect():
        attempts.append(1)
        raise OperationalError(2003, "private-host")

    monkeypatch.setattr(module, "connect", connect)
    assert module.main(["publish"]) == 2
    assert len(attempts) == 4  # initial attempt plus three retries
    assert len(sleeps) == 3
    events = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert [event["status"] for event in events] == ["retrying"] * 3 + ["failed"]
    assert [event["attempt"] for event in events] == [1, 2, 3, 4]
    assert events[-1]["code"] == "DB_UNAVAILABLE"
    assert events[-1]["retryExhausted"] is True
    assert len({event["runId"] for event in events}) == 1
    assert all(event["stage"] == "connect" and event["elapsedMs"] >= 0 for event in events)


def test_unknown_runtime_error_is_not_treated_as_transient_storage(cli, monkeypatch, capsys):
    module, provider, sleeps = cli
    closed = []

    class DB:
        def close(self):
            closed.append(True)

    class Store:
        def __init__(self, db):
            pass

        def publish(self, sender):
            raise RuntimeError("internal details and private-password")

    monkeypatch.setattr(module, "connect", DB)
    monkeypatch.setattr(module, "DartStore" if provider == "dart" else "NewsStore", Store)
    assert module.main(["publish"]) == 2
    assert closed == [True]
    assert not sleeps
    event = json.loads(capsys.readouterr().err)
    assert event["code"] == "INTERNAL_ERROR"
    assert event["stage"] == "publish"
    assert "private-password" not in str(event)


def test_once_does_not_retry_a_transient_connection_error(cli, monkeypatch):
    module, _, sleeps = cli
    monkeypatch.setattr(
        module, "connect", lambda: (_ for _ in ()).throw(OperationalError(2003, "offline"))
    )
    assert module.main(["publish", "--once"]) == 2
    assert not sleeps


def test_success_resets_consecutive_failure_budget_and_logs_counts(cli, monkeypatch, capsys):
    module, provider, sleeps = cli
    attempts, closed = [], []

    class DB:
        def close(self):
            closed.append(1)

    class Store:
        def __init__(self, db):
            pass

        def publish(self, sender):
            attempts.append(1)
            if len(attempts) == 3:
                return 5
            raise OperationalError(2013, "connection lost")

    monkeypatch.setattr(module, "connect", DB)
    monkeypatch.setattr(module, "DartStore" if provider == "dart" else "NewsStore", Store)
    assert module.main(["publish"]) == 2
    assert len(attempts) == len(closed) == 7
    output = capsys.readouterr()
    success = [json.loads(line) for line in output.out.splitlines()]
    assert success[0]["published"] == 5
    assert success[0]["status"] == "completed"
    assert success[0]["worker"] == provider


def test_retry_window_prevents_rescheduling_after_prolonged_failure(cli, monkeypatch):
    from imhear_market_data.core import document_worker

    module, _, sleeps = cli
    now = [0.0]
    monkeypatch.setattr(document_worker.time, "perf_counter", lambda: now[0])

    def connect():
        now[0] += 121
        raise OperationalError(2003, "offline")

    monkeypatch.setattr(module, "connect", connect)
    assert module.main(["publish"]) == 2
    assert len(sleeps) == 1


@pytest.mark.parametrize(
    ("error", "expected_attempts", "code"),
    [
        (psycopg.errors.InvalidPassword("private-token"), 1, "DB_ACCESS_DENIED"),
        (psycopg.OperationalError("private-host"), 4, "DB_UNAVAILABLE"),
    ],
)
def test_postgres_cli_retries_are_finite_and_logs_are_sanitized(
    cli, monkeypatch, capsys, error, expected_attempts, code
):
    module, provider, sleeps = cli
    attempts = []

    def connect():
        attempts.append(1)
        raise error

    monkeypatch.setattr(module, "connect", connect)
    assert module.main(["publish"]) == 2
    assert len(attempts) == expected_attempts
    assert len(sleeps) == expected_attempts - 1
    result = capsys.readouterr()
    assert "private" not in result.err + result.out
    assert json.loads(result.err.splitlines()[-1])["code"] == code
