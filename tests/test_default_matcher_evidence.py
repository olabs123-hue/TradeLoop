"""Reject incomplete or incorrectly labelled default matching measurements."""
import json
import pytest
from tools.default_matcher_evidence import INPUTS, EvidenceError, report


def fixture(tmp_path):
    for name, filename, flags in INPUTS:
        row = {
            "schema_version": 1,
            "scope": "single-process C++17 MatchingEngine::submit; not end-to-end",
            "orders": 100, "seed": 42,
            "reserved_order_capacity": flags[0],
            "reuse_trade_result": flags[1],
            "recycle_order_nodes": flags[2],
            "recycle_price_levels": flags[3],
            "recycle_order_index": flags[4],
            "p50_us": 1.0, "p95_us": 1.5, "p99_us": 2.0, "max_us": 3.0,
            "orders_per_sec": 500000.0,
            "operator_new_calls": 10 if name == "default" else 1,
            "orders_with_operator_new_calls": 8 if name == "default" else 1,
        }
        (tmp_path / filename).write_text(json.dumps(row))
    return tmp_path


def change(folder, filename, key, value):
    path = folder / filename
    row = json.loads(path.read_text())
    row[key] = value
    path.write_text(json.dumps(row))


def test_real_default_allocation_is_preserved(tmp_path):
    result = report(fixture(tmp_path))
    assert result["default_engine_zero_intercepted_allocations_proven_in_this_run"] is False
    assert result["production_zero_allocations_proven"] is False
    assert result["results"]["default"]["operator_new_calls"] == 10


def test_missing_variant_rejected(tmp_path):
    folder = fixture(tmp_path)
    (folder / "engine-profile-recycled-nodes.json").unlink()
    with pytest.raises(EvidenceError, match="missing/invalid"):
        report(folder)


def test_mislabelled_bounded_result_rejected(tmp_path):
    folder = fixture(tmp_path)
    change(folder, "engine-profile.json", "scope", "bounded matching only")
    with pytest.raises(EvidenceError, match="scope"):
        report(folder)


def test_mismatched_seed_rejected(tmp_path):
    folder = fixture(tmp_path)
    change(folder, "engine-profile-reused-result.json", "seed", 99)
    with pytest.raises(EvidenceError, match="different workload"):
        report(folder)


def test_zero_allocation_is_reported_but_not_generalized(tmp_path):
    folder = fixture(tmp_path)
    change(folder, "engine-profile.json", "operator_new_calls", 0)
    change(folder, "engine-profile.json", "orders_with_operator_new_calls", 0)
    outcome = report(folder)
    assert outcome["default_engine_zero_intercepted_allocations_proven_in_this_run"] is True
    assert outcome["production_zero_allocations_proven"] is False


def test_corrupt_allocation_count_rejected(tmp_path):
    folder = fixture(tmp_path)
    change(folder, "engine-profile.json", "operator_new_calls", -1)
    with pytest.raises(EvidenceError, match="invalid allocation"):
        report(folder)
