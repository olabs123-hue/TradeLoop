"""Reject incomplete or fabricated five-run zero-allocation benchmark evidence."""
import pytest

from benchmarks.default_bounded_5run import summarize


def sample():
    return {
        "instrumented_matching_submit_calls":20000,
        "instrumented_cancel_calls":5000,
        "intercepted_global_cpp_new_calls":0,
        "submit_p50_us":1.5,
        "submit_p99_us":2.9,
        "matching_only_submit_calls_per_sec":500000,
    }


def test_five_runs_and_medians():
    reports=[sample() for _ in range(5)]
    reports[4]["submit_p99_us"]=3.4
    result=summarize(reports)
    assert result["runs"]==5
    assert result["intercepted_cpp_new_calls"]==0
    assert result["submit_p99_microseconds"]["maximum"]==3.4


def test_wrong_count_rejected():
    with pytest.raises(AssertionError,match="five independent"):
        summarize([sample() for _ in range(4)])


def test_single_allocation_rejected():
    reports=[sample() for _ in range(5)]
    reports[2]["intercepted_global_cpp_new_calls"]=1
    with pytest.raises(AssertionError,match="allocation"):
        summarize(reports)


def test_invalid_timing_rejected():
    reports=[sample() for _ in range(5)]
    reports[0]["submit_p99_us"]=0
    with pytest.raises(AssertionError,match="timing"):
        summarize(reports)
