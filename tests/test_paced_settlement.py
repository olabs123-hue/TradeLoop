"""Fail-closed paced workload acceptance regression."""
import pytest
from tests.pg_paced_repeatability import summarize


def fixture():
    rows=[]
    for bots in (4,8):
        for i in range(3):
            rows.append({
                "bots": bots, "bot_prefix": f"pace{bots}r{i}",
                "trades_per_bot":20, "paced_workload_interval_ms_per_bot":200,
                "fills_observed": bots*20, "full_reconciliation_passed":True,
                "baseline_reconciliation_passed":True,
                "baseline_primary_events":100,
                "baseline_projected_events":100,
                "clamped_negative_samples":0, "p99_ms": 120.0 + i,
                "order_submission_completed_seconds":4.3,
            })
    return rows


def test_paced_acceptance_checks_all_720_fills():
    x=summarize(fixture())
    assert x["total_fills_reconciled"]==720
    assert x["all_paced_lab_budgets_met"] is True
    assert x["production_slo_proven"] is False
    assert len(x["cohorts"])==2


def test_paced_over_budget_is_reported_not_hidden():
    x=fixture()
    x[5]["p99_ms"]=2501.0
    report=summarize(x)
    assert report["all_paced_lab_budgets_met"] is False
    assert report["cohorts"][1]["worst_round_p99_ms"]==2501.0


@pytest.mark.parametrize("broken", ["missing", "reconcile", "pace", "nan", "duplicate"])
def test_paced_missing_or_misleading_rounds_fail_closed(broken):
    x=fixture()
    if broken=="missing":
        x.pop()
    elif broken=="reconcile":
        x[-1]["full_reconciliation_passed"]=False
    elif broken=="pace":
        x[-1]["paced_workload_interval_ms_per_bot"]=0
    elif broken=="nan":
        x[-1]["p99_ms"]=float("nan")
    elif broken=="duplicate":
        x[-1]["bot_prefix"]=x[-2]["bot_prefix"]
    with pytest.raises(AssertionError):
        summarize(x)
