"""Timing calculations independent of Kafka/PG connectivity."""
import pytest
from tests.pg_bot_latency import percentile, summarize_lags_ms


def test_nearest_rank_p99():
    assert percentile(list(range(1, 101)), .99) == 99
    assert percentile(list(range(1, 33)), .99) == 32


def test_postresponse_lag_samples_are_not_clamped():
    commit = {"a": 1_000_000, "b": 2_000_000, "c": 2_000_000}
    observed = {"a": 0, "b": 3_000_000, "c": 7_000_000}
    data = summarize_lags_ms(commit, observed, ["a", "b", "c"])
    assert data["pre_response_projected_samples"] == 1
    assert data["valid_nonnegative_lag_samples"] == 2
    assert data["p50_ms"] == 3.0
    assert data["p99_ms"] == 5.0
    assert data["max_ms"] == 5.0


def test_no_valid_samples_not_misreported():
    with pytest.raises(ValueError, match="no nonnegative"):
        summarize_lags_ms({"a": 100}, {"a": 20}, ["a"])
