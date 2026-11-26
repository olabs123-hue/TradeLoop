"""Pure formatting tests: no live PostgreSQL needed."""
import pytest
from exchangeapp.pg_metrics import format_metrics

def example():
    return {
        'ok': True, 'primary_fills': 2, 'projected_fills': 2,
        'pending_publisher_events': 0, 'missing_event_ids': 0,
        'extra_event_ids': 0, 'account_mismatches': 0,
        'missing_fill_ids': 0, 'extra_fill_ids': 0,
        'invalid_ledger_fills': 0, 'mismatched_fill_contents': 0,
    }

def test_valid_gauges():
    output = format_metrics(example())
    assert 'tradeloop_pg_reconcile_up 1\n' in output
    assert 'tradeloop_pg_reconcile_ok 1\n' in output
    assert 'tradeloop_pg_reconcile_primary_fills 2\n' in output
    assert 'tradeloop_pg_reconcile_pending_publisher_events 0\n' in output
    assert 'tradeloop_pg_reconcile_invalid_ledger_fills 0\n' in output

def test_no_invalid_metric_types():
    report = example()
    report['missing_event_ids'] = 'none'
    with pytest.raises(ValueError, match='invalid reconciliation metric'):
        format_metrics(report)

def test_failure_is_observable():
    report = example()
    report['ok'] = False
    report['missing_event_ids'] = 2
    output = format_metrics(report)
    assert 'tradeloop_pg_reconcile_ok 0\n' in output
    assert 'tradeloop_pg_reconcile_missing_event_ids 2\n' in output

def test_kafka_offset_lag_optional():
    output = format_metrics(example(), kafka_lag=7)
    assert 'tradeloop_kafka_projection_offset_lag 7\n' in output
    with pytest.raises(ValueError, match='invalid Kafka offset lag'):
        format_metrics(example(), kafka_lag=-1)
