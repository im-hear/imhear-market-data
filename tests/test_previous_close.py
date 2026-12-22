from datetime import date
from unittest.mock import MagicMock

import pytest

from imhear_market_data.alerts import set_reference


def register(db, business, reference, **options):
    set_reference(
        db,
        "live-paper",
        "005930",
        date.fromisoformat(business),
        date.fromisoformat(reference),
        "70000",
        **options,
    )


@pytest.mark.parametrize(
    "business,reference",
    [
        ("2026-12-03", "2026-12-02"),
        ("2026-12-21", "2026-12-18"),
        ("2026-02-19", "2026-02-13"),
        ("2026-01-02", "2025-12-30"),
        ("2026-05-04", "2026-04-30"),
    ],
)
def test_register_previous_session(business, reference):
    db = MagicMock()
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None
    register(db, business, reference)
    assert cursor.execute.call_count == 2
    assert cursor.execute.call_args.args[1][3] == date.fromisoformat(reference)
    db.commit.assert_called_once()


@pytest.mark.parametrize(
    "business,reference",
    [
        ("2026-12-21", "2026-12-19"),
        ("2026-12-21", "2026-12-20"),
        ("2026-12-21", "2026-12-17"),
        ("2026-12-21", "2026-12-21"),
        ("2026-12-21", "2026-12-22"),
        ("2026-12-20", "2026-12-18"),
        ("2026-12-25", "2026-12-24"),
        ("2026-02-19", "2026-02-18"),
        ("2026-01-02", "2025-12-31"),
        ("2100-01-05", "2100-01-04"),
    ],
)
def test_reject_invalid_dates_before_db_access(business, reference):
    db = MagicMock()
    with pytest.raises(ValueError):
        register(db, business, reference)
    db.cursor.assert_not_called()


def test_temporary_closures_from_cli(monkeypatch):
    from imhear_market_data import processing_cli

    db = MagicMock()
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None
    monkeypatch.setattr(processing_cli, "connect", lambda: db)
    args = processing_cli.parser().parse_args(
        "--dataset live-paper reference --symbol 005930 --price 70000 "
        "--business-date 2026-12-21 --reference-date 2026-12-16 "
        "--extra-closed-date 2026-12-17 --extra-closed-date 2026-12-18".split()
    )
    processing_cli.run(args)
    db.commit.assert_called_once()
    args.reference_date = date(2026, 12, 18)
    with pytest.raises(ValueError, match="preceding"):
        processing_cli.run(args)
    db.commit.assert_called_once()


def test_missing_calendar_does_not_fall_back_to_weekdays(monkeypatch):
    from imhear_market_data.core import krx

    db = MagicMock()
    monkeypatch.setattr(krx.holidays, "financial_holidays", lambda *a, **kw: {})
    krx.exchange_closures.cache_clear()
    with pytest.raises(ValueError, match="unavailable"):
        register(db, "2026-12-21", "2026-12-18")
    db.cursor.assert_not_called()
