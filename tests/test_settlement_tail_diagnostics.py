"""Guard timing semantics: no fabricated or additive stage latency claims."""
import pytest
from tests.settlement_tail_diagnostics import slowest_fill_timelines, stage_candidates


def test_tail_preserves_callback_order_and_ranks_actual_fill_samples():
    # Nanoseconds on the same monotonic clock.
    r = slowest_fill_timelines(
        {"fill:1":1_000_000_000,"fill:2":2_000_000_000,"fill:3":3_000_000_000},
        {"fill:1":1_010_000_000,"fill:2":2_200_000_000,"fill:3":2_990_000_000},
        {"fill:1":1_030_000_000,"fill:2":2_100_000_000,"fill:3":3_050_000_000},
        ["fill:1","fill:2","fill:3"],
    )
    assert [x["synthetic_event_id"] for x in r["slowest_fills"]] == ["fill:2","fill:3","fill:1"]
    assert r["slowest_fills"][0]["response_to_projection_ms"] == 100.0
    assert r["slowest_fills"][0]["projection_observed_before_ack_callback"] is True
    assert r["ack_callbacks_after_projection_count"] == 1
    assert r["ack_callbacks_before_order_response_count"] == 1
    assert r["root_cause_proven"] is False


def test_pre_response_projection_excluded_from_positive_tail():
    r=slowest_fill_timelines(
        {"a":2_000_000}, {"a":1_000_000}, {"a":1_500_000}, ["a"])
    assert r["pre_response_projection_samples"] == 1
    assert r["slowest_fills"] == []


@pytest.mark.parametrize("ack", [{}, {"a":"20"}, {"a":-1}])
def test_missing_invalid_ack_rejected(ack):
    with pytest.raises(ValueError):
        slowest_fill_timelines({"a":10},ack,{"a":30},["a"])


def test_duplicate_fill_rejected():
    with pytest.raises(ValueError, match="duplicate"):
        slowest_fill_timelines({"a":10},{"a":20},{"a":30},["a","a"])


def test_rank_stages_do_not_add_p99():
    r=stage_candidates({"outbox":{"operations":2,"p99_ms":40.0},
                        "consumer":{"operations":3,"p99_ms":15.0},
                        "empty":{"operations":0,"p99_ms":None}})
    assert [x["stage"] for x in r["ranked_stage_p99s"]] == ["outbox","consumer"]
    assert r["root_cause_proven"] is False
    assert "combined" not in r


def test_rank_missing_stage_value_fails():
    with pytest.raises(ValueError,match="invalid stage p99"):
        stage_candidates({"wrong":{"operations":1,"p99_ms":float("nan")}})
