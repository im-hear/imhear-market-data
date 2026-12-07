import copy
import os
import uuid

import pytest

from imhear_market_data.daily_storage import normalize, store


def snapshot():
    return {
        "source": "kiwoom-rest-daily",
        "environment": "paper",
        "symbol": "005930",
        "fetchedAt": "2026-12-07T09:36:58+00:00",
        "start": "2026-12-01",
        "end": "2026-12-07",
        "adjusted": False,
        "rows": [
            {
                "dt": "20261207",
                "open_pric": "-70000",
                "high_pric": "+71000",
                "low_pric": "69000",
                "cur_prc": "70500",
                "trde_qty": "0",
            }
        ],
    }


def test_normalize_preserves_date_source_and_raw():
    data = snapshot()
    bar = normalize(data)[0]
    assert bar["open_price"] == 70000
    assert bar["volume"] == 0
    assert str(bar["business_date"]) == "2026-12-07"
    assert bar["dataset"] == "live-kiwoom-paper"
    assert bar["raw_payload"] == data["rows"][0]
    assert bar["status"] == "provisional"


@pytest.mark.parametrize(
    "field,value",
    [("cur_prc", "72000"), ("trde_qty", "-1"), ("dt", "20261208"), ("open_pric", "NaN")],
)
def test_invalid_rows_rejected(field, value):
    data = snapshot()
    data["rows"][0][field] = value
    with pytest.raises(ValueError):
        normalize(data)


def test_adjusted_and_duplicate_rows_rejected():
    data = snapshot()
    data["adjusted"] = True
    with pytest.raises(ValueError):
        normalize(data)
    data = snapshot()
    data["rows"] *= 2
    with pytest.raises(ValueError):
        normalize(data)


@pytest.mark.skipif(os.getenv("PIPELINE_INTEGRATION") != "1", reason="MySQL required")
def test_daily_migration_idempotence_correction_stale_and_atomic_conflict():
    from imhear_market_data.rest_snapshot import initialize
    from imhear_market_data.storage import connect

    db = connect()
    bars = normalize(snapshot())
    bars[0]["dataset"] = "replay-kiwoom-" + uuid.uuid4().hex
    try:
        initialize(db)
        initialize(db)
        assert store(db, bars) == {"inserted": 1, "updated": 0, "unchanged": 0, "stale": 0}
        assert store(db, bars)["unchanged"] == 1
        newer = copy.deepcopy(bars)
        from datetime import timedelta

        newer[0]["fetched_at"] += timedelta(seconds=1)
        newer[0]["close_price"] = 70600
        newer[0]["raw_payload"]["cur_prc"] = "70600"
        assert store(db, newer)["updated"] == 1
        assert store(db, bars)["stale"] == 1
        conflict = copy.deepcopy(newer)
        conflict[0]["close_price"] = 70700
        conflict[0]["raw_payload"]["cur_prc"] = "70700"
        first = copy.deepcopy(newer[0])
        first["business_date"] -= timedelta(days=1)
        with pytest.raises(ValueError):
            store(db, [first, conflict[0]])
        with db.cursor() as c:
            c.execute(
                "SELECT close_price FROM market_rest_daily_bars WHERE dataset=%s",
                (bars[0]["dataset"],),
            )
            rows = c.fetchall()
            assert len(rows) == 1
            assert rows[0]["close_price"] == 70600
        db.commit()
    finally:
        db.close()


def test_cli_import_uses_snapshot_without_provider_credentials(tmp_path, monkeypatch, capsys):
    import json

    from imhear_market_data import daily_storage
    from imhear_market_data.cli import parser, run

    path = tmp_path / "daily.json"
    path.write_text(json.dumps(snapshot()))
    received = []
    monkeypatch.setattr(
        daily_storage, "persist", lambda data: received.append(data) or {"inserted": 1}
    )
    run(parser().parse_args(["daily-import", "--input", str(path)]))
    assert received == [snapshot()]
    assert json.loads(capsys.readouterr().out) == {"inserted": 1}


def test_cli_daily_store_keeps_raw_file_before_db_write(tmp_path, monkeypatch):
    import json

    from imhear_market_data import daily_storage
    from imhear_market_data.cli import parser, run
    from imhear_market_data.kiwoom_rest import KiwoomRest

    monkeypatch.setenv("MARKET_PROVIDER", "kiwoom")
    monkeypatch.setenv("KIWOOM_ENV", "paper")
    path = tmp_path / "daily.json"

    async def daily(*args):
        return snapshot()

    def persist(data):
        assert json.loads(path.read_text()) == data
        raise RuntimeError("Database unavailable")

    monkeypatch.setattr(KiwoomRest, "daily", daily)
    monkeypatch.setattr(daily_storage, "persist", persist)
    args = parser().parse_args(
        [
            "daily",
            "--symbol",
            "005930",
            "--start",
            "2026-12-01",
            "--end",
            "2026-12-07",
            "--output",
            str(path),
            "--store",
        ]
    )
    with pytest.raises(RuntimeError):
        run(args)
    assert json.loads(path.read_text()) == snapshot()
