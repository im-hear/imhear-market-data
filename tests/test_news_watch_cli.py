import json

import pytest

from imhear_market_data.news import __main__ as cli


def test_watch_defaults_delegate_the_packaged_hundred_companies(monkeypatch):
    seen = {}

    def run(args, targets, context):
        seen.update(
            interval=args.interval,
            budget=args.daily_budget,
            lookback=args.lookback_hours,
            targets=targets,
        )
        return 0

    monkeypatch.setattr(cli, "run_watch", run, raising=False)
    assert cli.main(["watch", "--once"]) == 0
    assert seen["interval"] is None and seen["budget"] == 20000 and seen["lookback"] == 2
    assert len(seen["targets"]) == 100
    assert seen["targets"][0]["symbol"] == "005930"


@pytest.mark.parametrize(
    "args",
    [
        ["--interval", "0"],
        ["--interval", "nan"],
        ["--daily-budget", "25001"],
        ["--lookback-hours", "505"],
    ],
)
def test_watch_invalid_configuration_is_safe_and_has_no_database_access(args, capsys):
    assert cli.main(["watch", "--once", *args]) == 2
    error = json.loads(capsys.readouterr().err.splitlines()[-1])
    assert error["code"] == "INVALID_CONFIGURATION"


def test_interrupted_watch_once_is_not_reported_as_success(monkeypatch, capsys):
    def stopped(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "run_watch", stopped)
    assert cli.main(["watch", "--once"]) == 130
    assert json.loads(capsys.readouterr().out)["status"] == "stopped"


def test_invalid_schedule_file_is_rejected_before_connecting(tmp_path, capsys):
    path = tmp_path / "bad.json"
    path.write_text("{}", encoding="utf-8")
    assert cli.main(["watch", "--schedule", str(path), "--once"]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "INVALID_CONFIGURATION"
