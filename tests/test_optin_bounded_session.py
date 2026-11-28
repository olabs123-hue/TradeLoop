"""Opt-in fixed-grid executable must be protocol-equivalent within its limits."""
import json
import subprocess
from pathlib import Path

import pytest

from exchangeapp.core import Exchange

ROOT = Path(__file__).resolve().parents[1]
DEFAULT = str(ROOT / "build" / "matching_session")
BOUNDED = str(ROOT / "build" / "bounded_matching_session")


def execute(executable, commands, *flags):
    result = subprocess.run([executable, *flags], input="\n".join(commands) + "\n",
                            capture_output=True, text=True, check=True, timeout=15)
    return [json.loads(line) for line in result.stdout.splitlines()]


def test_bounded_protocol_and_fill_fifo():
    commands = [
        "N 1 S 105 2",
        "N 2 S 100 2",
        "N 3 S 100 1",
        "N 4 B 101 3",
        "C 1",
        "N 5 B 99 1",
        "N 6 S 99 1",
        "C 5",
        "N 7 B 100 1",
    ]
    assert execute(BOUNDED, commands) == execute(DEFAULT, commands)
    assert execute(BOUNDED, commands, "--skip-output", str(len(commands)-1)) == execute(DEFAULT, commands)[-1:]


def test_bounded_only_rejects_explicit_domain_exhaustion():
    # Never silently change semantics for IDs / tick prices outside the
    # documented finite grid. A rejected ID remains available for later use.
    a = execute(BOUNDED, ["N 1 S 4097 1", "N 1 S 100 1", "N 100001 B 101 1"])
    assert [r["accepted"] for r in a] == [False, True, True]
    # Sparse external 64-bit IDs do not index huge numeric arrays.
    b = execute(BOUNDED, ["N 4503599627370496 S 99 1",
                          "N 4503599627370496 S 99 1"])
    assert b[0]["accepted"] and not b[1]["accepted"]
    assert b[1]["reason"] == "duplicate order ID"


def test_optin_path_runs_same_fake_money_exchange(tmp_path):
    default = Exchange(str(tmp_path / "default.sqlite3"), DEFAULT)
    bounded = Exchange(str(tmp_path / "bounded.sqlite3"), BOUNDED)
    for exchange in (default, bounded):
        exchange.seed("buyer", 5000, 0)
        exchange.seed("seller", 0, 10)
        exchange.place("seller", "sell-a", "sell", 100, 4)
        exchange.place("seller", "sell-b", "sell", 100, 2)
        exchange.place("buyer", "buy-a", "buy", 102, 3)
        exchange.cancel("seller", 2)
        exchange.place("buyer", "buy-b", "buy", 100, 1)
    assert default.state()["state_hash"] == bounded.state()["state_hash"]
    assert bounded.replay_audit()["ok"]
    assert default.replay_audit()["ok"]


def test_actual_bounded_command_session_matching_has_zero_intercepted_news():
    # Same bounded executable that can be selected by Exchange, not the
    # standalone C++ microbenchmark. 5,000 four-order cycles and cancels.
    commands = []
    for i in range(5000):
        base = i * 4 + 1
        commands.extend([
            f"N {base} S 100 1",
            f"N {base+1} S 100 1",
            f"N {base+2} S 102 1",
            f"C {base+2}",
            f"N {base+3} B 100 2",
        ])
    process = subprocess.run(
        [BOUNDED, "--allocation-audit"],
        input="\n".join(commands) + "\n",
        text=True, capture_output=True, check=True, timeout=25,
    )
    assert process.stdout == ""
    assert "ALLOC_AUDIT " in process.stderr
    metrics = dict(part.split("=", 1) for part in
                   process.stderr.split("ALLOC_AUDIT ", 1)[1].strip().split())
    assert metrics == {
        "processed": "25000", "submitted": "20000",
        "canceled": "5000", "rejected": "0",
        "intercepted_new_calls": "0",
    }


def test_matching_p99_throughput_and_allocations_measured_on_same_engine():
    commands = []
    for i in range(5000):
        base = 4*i+1
        commands.extend([
            f"N {base} S 100 1", f"N {base+1} S 100 1",
            f"N {base+2} S 102 1", f"C {base+2}",
            f"N {base+3} B 100 2",
        ])
    process = subprocess.run(
        [BOUNDED, "--profile-matching"],
        input="\n".join(commands) + "\n",
        text=True, capture_output=True, check=True, timeout=25,
    )
    assert not process.stdout
    assert "MATCH_PROFILE " in process.stderr
    report = dict(part.split("=", 1) for part in
                  process.stderr.split("MATCH_PROFILE ", 1)[1].strip().split())
    assert report["submitted"] == "20000"
    assert report["canceled"] == "5000"
    assert report["rejected"] == "0"
    assert report["intercepted_new_calls"] == "0"
    assert float(report["submit_p99_us"]) > 0
    assert float(report["submit_calls_per_sec"]) > 0
