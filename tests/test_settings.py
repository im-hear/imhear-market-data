import pytest


def test_environment_requires_explicit_valid_value(monkeypatch):
    from imhear_market_data.settings import environment

    monkeypatch.delenv("KIS_ENV", raising=False)
    with pytest.raises(ValueError):
        environment()
    monkeypatch.setenv("KIS_ENV", "paper")
    assert environment() == "paper"
    monkeypatch.setenv("KIS_ENV", "production")
    with pytest.raises(ValueError):
        environment()
