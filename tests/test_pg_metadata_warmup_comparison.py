"""Metadata warmup checks and comparison reject falsified improvement claims."""
from types import SimpleNamespace
import pytest
from tests.pg_bot_latency import warm_producer_topic_metadata
from tests.pg_metadata_warmup_comparison import summarize


class Producer:
    def __init__(self, success=True):
        self.calls = 0
        self.success = success
    def list_topics(self, topic, timeout):
        self.calls += 1
        return SimpleNamespace(topics={
            topic:SimpleNamespace(error=None if self.success else "bad",partitions={0:object()})
        })


def test_metadata_warmup_resolves_topic_without_publishing():
    p=Producer()
    seconds=warm_producer_topic_metadata(p,"tradeloop.pgprimary.v1")
    assert p.calls==1 and seconds>=0


def test_metadata_failure_fails_closed():
    with pytest.raises(RuntimeError,match="metadata"):
        warm_producer_topic_metadata(Producer(False),"tradeloop.pgprimary.v1")


def fixture(warmed,prefix):
    return {
        "bots":4, "trades_per_bot":20, "paced_workload_interval_ms_per_bot":500,
        "producer_metadata_warmed_before_timing":warmed,
        "producer_metadata_warmup_seconds":0.025 if warmed else None,
        "fills_observed":80, "full_reconciliation_passed":True,
        "baseline_reconciliation_passed":True, "clamped_negative_samples":0,
        "valid_nonnegative_lag_samples":80,
        "p99_ms":42.0 if warmed else 100.0,
        "order_submission_completed_seconds":9.75, "bot_prefix":prefix,
        "slow_fill_timeline_diagnostics":{
            "sample_count":80,"root_cause_proven":False,
            "slowest_fills":[{"synthetic_event_id":"fill:1","response_to_projection_ms":100.0}]
        },
        "stage_operation_timings_ms":{"producer_batch_flush":{"p99_ms":34.0}},
    }


def test_paired_report_keeps_causal_claim_false():
    result=summarize(fixture(False,"Cold4"),fixture(True,"Warm4"))
    assert result["total_reconciled_fills"]==160
    assert result["observed_warm_minus_cold_p99_ms"]==-58.0
    assert result["causal_improvement_proven"] is False


def test_missing_warmed_proof_rejected():
    a,b=fixture(False,"Cold4"),fixture(True,"Warm4")
    b["producer_metadata_warmup_seconds"]=None
    with pytest.raises(AssertionError,match="metadata"):
        summarize(a,b)


def test_repeated_accounts_rejected():
    with pytest.raises(AssertionError,match="separate"):
        summarize(fixture(False,"Same"),fixture(True,"Same"))


def test_invalid_reconciliation_rejected():
    a,b=fixture(False,"Cold4"),fixture(True,"Warm4")
    b["full_reconciliation_passed"]=False
    with pytest.raises(AssertionError,match="incomplete"):
        summarize(a,b)
