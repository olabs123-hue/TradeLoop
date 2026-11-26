"""Persistent sidecar must never see uncommitted trades or change settlement."""
import json
import subprocess
import time
from pathlib import Path
from exchangeapp.core import Exchange, TradingError
from exchangeapp.matcher_mirror import CommittedMatcherMirror

BINARY = str(Path(__file__).resolve().parents[1] / "build" / "matching_session")


def expected_replay(exchange):
    with exchange.tx() as db:
        rows = exchange.rows(db, "SELECT kind,order_id,side,price,quantity FROM commands ORDER BY seq")
    commands = [
        f"C {c['order_id']}" if c['kind']=="C" else
        f"N {c['order_id']} {c['side']} {c['price']} {c['quantity']}"
        for c in rows
    ]
    if not commands:
        return []
    p = subprocess.run([BINARY], input="\n".join(commands)+"\n",
                       text=True, capture_output=True, timeout=10, check=True)
    return [json.loads(line) for line in p.stdout.splitlines()]


def test_mirror_matches_canonical_and_survives_kill(tmp_path):
    x = Exchange(str(tmp_path/"trading.sqlite3"), BINARY)
    with CommittedMatcherMirror(x.path, BINARY) as mirror:
        assert mirror.sync()["committed_commands"] == 0
        x.seed("seller", 0, 12)
        x.seed("buyer", 5000, 0)
        sell = x.place("seller", "sell", "sell", 100, 8)
        assert mirror.sync()["committed_commands"] == 1
        assert mirror.results() == expected_replay(x)
        buy = x.place("buyer", "buy", "buy", 105, 3)
        assert len(buy["fills"]) == 1
        mirror.sync()
        assert mirror.results() == expected_replay(x)
        before = x.state()["state_hash"]
        x.inject_failure = "before_commit"
        try:
            x.place("buyer", "would-rollback", "buy", 110, 1)
            assert False, "expected failure"
        except TradingError:
            pass
        del x.inject_failure
        assert x.state()["state_hash"] == before
        assert mirror.sync()["committed_commands"] == 2
        assert mirror.results() == expected_replay(x)
        mirror._proc.kill()  # simulated worker death; NOT exchange death
        mirror._proc.wait(timeout=5)
        assert mirror.sync()["committed_commands"] == 2
        assert mirror.results() == expected_replay(x)
        assert x.cancel("seller", sell["order"]["id"])["canceled"]
        assert mirror.sync()["committed_commands"] == 3
        assert mirror.results() == expected_replay(x)
        assert x.replay_audit()["ok"]


def test_mirror_detects_rewritten_history_on_restore(tmp_path):
    x = Exchange(str(tmp_path/"trading.sqlite3"), BINARY)
    x.seed("one", 2000, 10)
    with CommittedMatcherMirror(x.path, BINARY) as mirror:
        x.place("one", "first", "sell", 100, 1)
        before=mirror.sync()
        # A deliberately different COMMITTED command history with the same
        # sequence count must force worker rebuild, never reuse stale state.
        with x.tx() as db:
            db.execute("UPDATE commands SET price=101 WHERE seq=1")
        new=mirror.sync()
        assert new["worker_pid"] != before["worker_pid"]
        assert mirror.results()==expected_replay(x)
