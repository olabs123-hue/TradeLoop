"""Reject incomplete consumer restart timing or misleading HA claims."""
import pytest
from tests.pg_consumer_recovery_repeatability import summarize

def valid(i):
    return {
      "actual_sigkill": True, "same_group_fill_redelivered": True,
      "full_primary_projection_reconciliation": True,
      "ledger_postings_per_fill": 4, "duplicate_events_skipped": 1,
      "child_kill_to_full_reconciliation_seconds": 2.0+i,
      "fault_initiation_to_verified_recovery_seconds": 3.0+i,
      "consumer_group": "group-"+str(i), "projection_schema": "schema_"+str(i)
    }

def test_three_fresh_consumer_recoveries():
    r=summarize([valid(i) for i in range(3)])
    assert r["trials"]==3 and r["p99_nearest_rank_seconds"]==4.0
    assert r["automatic_production_consumer_supervision_proven"] is False

def test_missing_trial_is_rejected():
    with pytest.raises(AssertionError,match="required independent"):
        summarize([valid(0),valid(1)])

def test_nonindependent_consumer_group_is_rejected():
    rows=[valid(i) for i in range(3)]
    rows[2]["consumer_group"]=rows[0]["consumer_group"]
    with pytest.raises(AssertionError,match="non-independent"):
        summarize(rows)

@pytest.mark.parametrize("field,value",[
  ("actual_sigkill",False),("same_group_fill_redelivered",False),
  ("full_primary_projection_reconciliation",False),
  ("ledger_postings_per_fill",3),("duplicate_events_skipped",0)
])
def test_missing_crash_or_dedup_evidence_fails(field,value):
    rows=[valid(i) for i in range(3)]
    rows[0][field]=value
    with pytest.raises(AssertionError,match="incomplete"):
        summarize(rows)

@pytest.mark.parametrize("value",[float("nan"),float("inf"),-1,"2.1",True])
def test_invalid_recovery_seconds_fails(value):
    rows=[valid(i) for i in range(3)]
    rows[1]["child_kill_to_full_reconciliation_seconds"]=value
    with pytest.raises(AssertionError,match="invalid"):
        summarize(rows)

def test_twenty_fresh_consumer_recoveries():
    report=summarize([valid(i) for i in range(20)],expected_trials=20)
    assert report["trials"]==20
    assert len(report["fault_initiation_to_verified_recovery_seconds"])==20


def test_twenty_mode_fails_closed_on_missing_trial():
    with pytest.raises(AssertionError,match="required independent"):
        summarize([valid(i) for i in range(19)],expected_trials=20)
