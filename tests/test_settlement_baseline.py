"""Prevent historical Kafka replay from polluting per-cohort settlement p99."""
import pytest

from tests.pg_bot_latency import wait_for_reconciled_baseline


def snapshot(ready=False):
    return {
        "ok": ready,
        "primary_events": 120,
        "processed_events": 120 if ready else 60,
    }


def test_waits_until_old_events_and_outbox_are_caught_up():
    checks = iter([snapshot(), snapshot(True), snapshot(True)])
    pending = iter([True, False])
    state = wait_for_reconciled_baseline(
        lambda: next(checks), lambda: next(pending),
        lambda: [], timeout=1, poll_seconds=0,
    )
    assert state["baseline_reconciliation_passed"] is True
    assert state["baseline_primary_events"] == 120
    assert state["baseline_projected_events"] == 120
    assert state["baseline_reconciliation_attempts"] == 2


def test_outbox_must_be_empty_even_if_projection_is_reconciled():
    checks = iter([snapshot(True), snapshot(True)])
    pending = iter([True, False])
    result = wait_for_reconciled_baseline(
        lambda: next(checks), lambda: next(pending), lambda: [],
        timeout=1, poll_seconds=0,
    )
    assert result["baseline_reconciliation_attempts"] == 2


def test_background_failure_interrupts_warmup():
    with pytest.raises(RuntimeError, match="baseline catch-up failed"):
        wait_for_reconciled_baseline(
            lambda: snapshot(), lambda: True,
            lambda: ["Kafka unavailable"], timeout=1, poll_seconds=0,
        )


def test_timeout_fails_closed_instead_of_timing_backlog():
    with pytest.raises(TimeoutError, match="preexisting events"):
        wait_for_reconciled_baseline(
            lambda: snapshot(), lambda: True, lambda: [],
            timeout=0, poll_seconds=0,
        )
