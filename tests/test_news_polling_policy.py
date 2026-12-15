import json
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from imhear_market_data.news.polling import DEFAULT_CONFIG, PollingPolicy, read_policy

KST = ZoneInfo("Asia/Seoul")


def stamp(value):
    return datetime.fromisoformat(value).replace(tzinfo=KST)


@pytest.mark.parametrize(
    "value,seconds",
    [
        ("2026-12-14T07:59:59", 3600),
        ("2026-12-14T08:00:00", 600),
        ("2026-12-14T15:59:59", 600),
        ("2026-12-14T16:00:00", 900),
        ("2026-12-14T18:59:59", 900),
        ("2026-12-14T19:00:00", 3600),
        ("2026-12-12T10:00:00", 3600),
        ("2026-12-13T10:00:00", 3600),
        ("2026-05-01T10:00:00", 3600),
        ("2026-06-03T10:00:00", 3600),
        ("2026-07-17T10:00:00", 3600),
        ("2026-12-25T10:00:00", 3600),
        ("2026-12-31T10:00:00", 3600),
        ("2027-12-31T10:00:00", 3600),
    ],
)
def test_default_bands_use_korean_exchange_days(value, seconds):
    policy = read_policy(DEFAULT_CONFIG)
    assert isinstance(policy, PollingPolicy)
    assert policy.interval_at(stamp(value)) == seconds


@pytest.mark.parametrize(
    "value,expected",
    [
        ("2026-12-14T07:55:00", "2026-12-14T08:00:00"),
        ("2026-12-14T15:59:00", "2026-12-14T16:00:00"),
        ("2026-12-14T16:00:01", "2026-12-14T16:15:00"),
        ("2026-12-14T18:59:00", "2026-12-14T19:00:00"),
        ("2026-12-14T23:59:00", "2026-12-15T00:00:00"),
        ("2026-12-25T08:01:00", "2026-12-25T09:00:00"),
    ],
)
def test_next_slot_observes_boundaries_without_replaying_missed_ticks(value, expected):
    policy = read_policy(DEFAULT_CONFIG)
    actual = policy.next_run(stamp(value))
    assert actual == stamp(expected)
    assert policy.next_run(stamp(value).astimezone(ZoneInfo("UTC"))) == actual


def test_configured_special_closure_and_opening_override_exchange_rules(tmp_path):
    config = json.loads(DEFAULT_CONFIG.read_text(encoding="utf-8"))
    config["extraClosedDates"] = ["2026-12-14"]
    config["extraOpenDates"] = ["2026-12-12"]
    config["tradingDayBands"][1]["intervalSeconds"] = 300
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    policy = read_policy(path)
    assert policy.interval_at(stamp("2026-12-14T10:00:00")) == 3600
    assert policy.interval_at(stamp("2026-12-12T10:00:00")) == 300


@pytest.mark.parametrize(
    "change",
    [
        lambda c: c.update(timeZone="UTC"),
        lambda c: c["tradingDayBands"][0].update(start="01:00"),
        lambda c: c["tradingDayBands"][1].update(start="25:00"),
        lambda c: c["tradingDayBands"][1].update(intervalSeconds=0),
        lambda c: c["tradingDayBands"][1].update(intervalSeconds=True),
        lambda c: c["tradingDayBands"].reverse(),
        lambda c: c.update(extraClosedDates=["2026-12-14"], extraOpenDates=["2026-12-14"]),
        lambda c: c.update(extraClosedDates=["not-a-date"]),
        lambda c: c.update(unrecognized=True),
    ],
)
def test_invalid_configuration_fails_before_external_io(tmp_path, change):
    config = json.loads(DEFAULT_CONFIG.read_text(encoding="utf-8"))
    change(config)
    path = tmp_path / "bad.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(ValueError):
        read_policy(path)


def test_synthetic_daily_slots_match_the_proposed_request_budget():
    policy = read_policy(DEFAULT_CONFIG)
    for day, expected in [("2026-12-14", 73), ("2026-12-12", 24), ("2026-12-25", 24)]:
        begin = stamp(day + "T00:00:00")
        end = begin + timedelta(days=1)
        tick = policy.next_run(begin - timedelta(microseconds=1))
        count = 0
        while tick < end:
            count += 1
            tick = policy.next_run(tick)
        assert count == expected


def test_naive_clock_is_rejected():
    with pytest.raises(ValueError):
        read_policy(DEFAULT_CONFIG).next_run(datetime(2026, 12, 14, 8))


def test_verified_2026_weekday_exchange_closures():
    from imhear_market_data.news.polling import exchange_closures

    expected = {
        "2026-01-01",
        "2026-02-16",
        "2026-02-17",
        "2026-02-18",
        "2026-03-02",
        "2026-05-01",
        "2026-05-05",
        "2026-05-25",
        "2026-06-03",
        "2026-07-17",
        "2026-08-17",
        "2026-09-24",
        "2026-09-25",
        "2026-10-05",
        "2026-10-09",
        "2026-12-25",
        "2026-12-31",
    }
    assert {d.isoformat() for d in exchange_closures(2026) if d.weekday() < 5} == expected


def test_year_boundary_keeps_the_new_year_closed_day_schedule():
    policy = read_policy()
    assert policy.next_run(stamp("2026-12-31T23:30:00")) == stamp("2027-01-01T00:00:00")
    assert policy.interval_at(stamp("2027-01-01T09:00:00")) == 3600
