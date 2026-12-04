from decimal import Decimal


def test_thresholds_are_inclusive_and_highest_stage_only():
    from imhear_market_data.alerts import daily_stage

    assert daily_stage(Decimal("110"), Decimal("100")) == ("up", 10)
    assert daily_stage(Decimal("95"), Decimal("100")) == ("down", 5)
    assert daily_stage(Decimal("102.99"), Decimal("100")) is None
    assert daily_stage(Decimal("0"), Decimal("0")) is None
