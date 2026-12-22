import asyncio
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from imhear_market_data import previous_close as worker

DAY = date(2026, 2, 19)
PRIOR = date(2026, 2, 13)


def snapshot(**fields):
    return {
        "source": "kiwoom-rest-daily",
        "environment": "paper",
        "symbol": "005930",
        "fetchedAt": "2026-02-19T00:00:00+00:00",
        "start": PRIOR.isoformat(),
        "end": PRIOR.isoformat(),
        "adjusted": False,
        "rows": [
            dict(
                dt="20260213",
                open_pric="100",
                high_pric="110",
                low_pric="90",
                cur_prc="+105",
                trde_qty="123",
            )
        ],
        **fields,
    }


@pytest.fixture
def setup_worker(monkeypatch):
    api = SimpleNamespace(environment="paper", daily=AsyncMock(return_value=snapshot()))
    db = MagicMock()
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None
    monkeypatch.setattr(worker, "connect", lambda: db)
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())
    return api, db, cursor


def test_holiday_gap_duplicate_and_conflict(setup_worker):
    api, db, cursor = setup_worker
    assert asyncio.run(worker.collect(api, ["005930"] * 2, DAY))
    api.daily.assert_awaited_once_with("005930", PRIOR, PRIOR)
    assert cursor.execute.call_args.args[1] == ("live-kiwoom-paper", "005930", DAY, PRIOR, 105)
    cursor.fetchone.return_value = dict(reference_date=PRIOR, price=105)
    assert asyncio.run(worker.collect(api, ["005930"], DAY))
    assert cursor.execute.call_count == 3
    cursor.fetchone.return_value["price"] = 106
    assert not asyncio.run(worker.collect(api, ["005930"], DAY))
    assert cursor.execute.call_count == 4
    db.rollback.assert_called_once()
    assert db.close.call_count == 3


def test_closures(setup_worker):
    api, db, _ = setup_worker
    for day in (DAY, date(2026, 2, 15), date(2026, 2, 17)):
        assert asyncio.run(worker.collect(api, ["005930"], day, frozenset({DAY})))
    api.daily.assert_not_called()
    db.cursor.assert_not_called()
    assert asyncio.run(worker.collect(api, ["005930"], date(2026, 2, 20), frozenset({DAY})))
    api.daily.assert_awaited_once_with("005930", PRIOR, PRIOR)


@pytest.mark.parametrize(
    "fields",
    [
        dict(adjusted=True),
        dict(environment="real"),
        dict(symbol="000660"),
        dict(start="2026-02-12", rows=[dict(snapshot()["rows"][0], dt="20260212")]),
        dict(rows=[dict(snapshot()["rows"][0], trde_qty="0")]),
    ],
)
def test_invalid_bar_never_writes(setup_worker, fields):
    api, db, _ = setup_worker
    api.daily.return_value = snapshot(**fields)
    assert not asyncio.run(worker.collect(api, ["005930"], DAY))
    db.cursor.assert_not_called()


def test_retry_exhaustion_and_failure_isolation(setup_worker, caplog):
    api, db, _ = setup_worker
    api.daily.side_effect = [snapshot(rows=[])] * 3 + [RuntimeError("private"), snapshot()]
    assert not asyncio.run(worker.collect(api, ["000660", "035420", "005930"], DAY))
    assert worker.asyncio.sleep.await_count == 2
    assert "private" not in caplog.text
    assert caplog.text.count("status=failed") == 2
    db.commit.assert_called_once()


def test_delayed_bar_recovers(setup_worker):
    api, db, _ = setup_worker
    api.daily.side_effect = [snapshot(rows=[]), snapshot()]
    assert asyncio.run(worker.collect(api, ["005930"], DAY))
    db.commit.assert_called_once()


def test_schedule_catch_up_and_next_day(monkeypatch):
    clock = MagicMock()
    clock.now.side_effect = [
        datetime(2026, 2, day, hour, tzinfo=worker.SEOUL)
        for day, hour in [(19, 8), (19, 10), (19, 11), (20, 9)]
    ]
    monkeypatch.setattr(worker, "datetime", clock)
    monkeypatch.setattr(worker, "environment", lambda: "paper")
    monkeypatch.setattr(
        worker.asyncio, "sleep", AsyncMock(side_effect=[None, None, None, TimeoutError])
    )
    collect = AsyncMock()
    monkeypatch.setattr(worker, "collect", collect)
    args = SimpleNamespace(
        extra_closed_date=[],
        once=False,
        symbols=["005930"],
        at=datetime.strptime("08:30", "%H:%M").time(),
    )
    with pytest.raises(TimeoutError):
        asyncio.run(worker.run(args))
    assert [call.args[2] for call in collect.await_args_list] == [DAY, date(2026, 2, 20)]
