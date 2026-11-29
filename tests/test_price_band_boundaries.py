"""Pure boundary regressions for the configured SIM price collar.

These tests intentionally do not need a compiled matching executable or a database.
"""
import pytest

from exchangeapp.price_bands import (
    MAX_GRID_TICKS,
    configured_band,
    validate_band_pair,
    validate_limit_price,
)


@pytest.mark.parametrize("low,high", [
    (1, 1),
    (1, MAX_GRID_TICKS),
    (2**54 - MAX_GRID_TICKS, 2**54 - 1),
])
def test_valid_band_inclusive_endpoints(low, high):
    assert validate_band_pair(low, high) == (low, high)


@pytest.mark.parametrize("low,high", [
    (0, 1),
    (-1, 1),
    (2, 1),
    (1, MAX_GRID_TICKS + 1),
    (1, 2**54),
    (True, 10),
    (1, False),
    (1.0, 10),
])
def test_invalid_collar_boundaries_fail_closed(low, high):
    with pytest.raises(ValueError, match="price band"):
        validate_band_pair(low, high)


def test_configured_symbol_and_price_endpoints(monkeypatch):
    monkeypatch.setenv("TRADELOOP_PRICE_LOW", "95")
    monkeypatch.setenv("TRADELOOP_PRICE_HIGH", "105")
    assert configured_band() == (95, 105)
    validate_limit_price(95)
    validate_limit_price(105)
    for price in (94, 106):
        with pytest.raises(ValueError, match="price outside band"):
            validate_limit_price(price)
    with pytest.raises(ValueError, match="unsupported symbol"):
        configured_band("OTHER")


@pytest.mark.parametrize("low,high", [("garbage", "100"), ("95", "oops")])
def test_invalid_environment_configuration_fails_closed(monkeypatch, low, high):
    monkeypatch.setenv("TRADELOOP_PRICE_LOW", low)
    monkeypatch.setenv("TRADELOOP_PRICE_HIGH", high)
    with pytest.raises(ValueError, match="invalid SIM price band"):
        configured_band()
