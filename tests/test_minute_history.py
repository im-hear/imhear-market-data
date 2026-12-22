from datetime import date, datetime
from unittest.mock import MagicMock

import httpx
import pytest
from test_kiwoom_rest import execute, token
from test_kiwoom_snapshot import NOW, ROW, pages

from imhear_market_data.minute_history import completed, restore

START = date(2026, 11, 30)
SYMBOL = "005930"


def test_full_window_uses_continuation_and_excludes_open_and_older_minutes(monkeypatch):
    def handler(request):
        if request.url.path == "/oauth2/token":
            return token()
        second = request.headers.get("next-key") == "next"
        rows = (
            ["20261130090000", "20261127090000"]
            if second
            else ["20261207090100", "20261207090000", "20261204090000"]
        )
        return httpx.Response(
            200,
            headers={"cont-yn": "Y", "next-key": "next"},
            json=dict(pages(*(dict(ROW, cntr_tm=t) for t in rows))[0], return_code=0),
        )

    result = execute(monkeypatch, handler, lambda api: api.minutes(SYMBOL, NOW.date(), since=START))
    assert len(result) == 2
    bars = completed(SYMBOL, result, START, NOW, set())
    assert [t.day for t, _ in bars] == [30, 4, 7]
    assert bars[-1][1]["previousTradingDay"] == "2026-12-04"


def test_skip_existing_ticks_rest_and_rollback():
    rows = completed(SYMBOL, pages(ROW, dict(ROW, cntr_tm="20261204090000")), START, NOW, set())
    db = MagicMock()
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = [{"minute": rows[0][0]}]
    assert restore(db, "live-kiwoom-paper", SYMBOL, rows) == 1
    assert cursor.executemany.call_args.args[1][0][2] == datetime(2026, 12, 7)
    cursor.fetchall.return_value = [{"minute": t} for t, _ in rows]
    assert restore(db, "live-kiwoom-paper", SYMBOL, rows) == 0
    cursor.executemany.assert_called_once()
    cursor.fetchall.return_value = []
    cursor.executemany.side_effect = RuntimeError()
    with pytest.raises(RuntimeError):
        restore(db, "live-kiwoom-paper", SYMBOL, rows)
    db.rollback.assert_called_once()


def test_reject_closed_session_and_duplicates():
    with pytest.raises(ValueError):
        completed(SYMBOL, pages(ROW), START, NOW, {NOW.date()})
    with pytest.raises(ValueError):
        completed(SYMBOL, pages(ROW, dict(ROW, trde_qty="2")), START, NOW, set())
