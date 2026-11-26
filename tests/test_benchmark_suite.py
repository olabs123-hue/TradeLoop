"""Validation for benchmark percentile and honest summary aggregation."""
import pytest
from tools.benchmark_suite import percentile, summarize

def test_percentiles_interpolate_and_validate():
    assert percentile([4.,1.,3.,2.],0)==1.
    assert percentile([4.,1.,3.,2.],50)==2.5
    assert percentile([4.,1.,3.,2.],100)==4.
    assert percentile([1.,3.,9.],95)==pytest.approx(8.4)
    with pytest.raises(ValueError):percentile([],50)
    with pytest.raises(ValueError):percentile([1.],101)

def test_aggregate_repeated_trials_not_best_case():
    rows=[
        dict(trades=10,trades_per_second=100,order_pair_p50_ms=2.,order_pair_p95_ms=3.,
             order_pair_p99_ms=4.,balanced_ledger=True,deterministic_replay=True),
        dict(trades=10,trades_per_second=200,order_pair_p50_ms=4.,order_pair_p95_ms=6.,
             order_pair_p99_ms=8.,balanced_ledger=True,deterministic_replay=True),
        dict(trades=10,trades_per_second=999,order_pair_p50_ms=6.,order_pair_p95_ms=9.,
             order_pair_p99_ms=12.,balanced_ledger=True,deterministic_replay=False),
    ]
    value=summarize(rows,[10])[0]
    assert value["median_trades_per_second"]==200
    assert value["median_order_pair_p99_ms"]==8
    assert value["range_throughput_trades_per_second"]==[100,999]
    assert value["all_accounting_and_replay_checks_passed"] is False
