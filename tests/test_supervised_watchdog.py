"""Genuine local supervisor subprocess-kill and local alert-log tests."""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from monitoring.reconciliation_watchdog import append_local_event
from monitoring.supervised_watchdog import supervise


def read_jsonl(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def wait_until(predicate, timeout=3.0):
    limit = time.monotonic() + timeout
    while time.monotonic() < limit:
        if predicate():
            return True
        time.sleep(.05)
    return False


class SupervisorTests(unittest.TestCase):
    def test_output_log_permissions_and_newline_records(self):
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp) / "events.jsonl"
            append_local_event(p, {"transition":"firing","notification_sent":False})
            append_local_event(p, {"transition":"resolved","notification_sent":False})
            self.assertEqual([x["transition"] for x in read_jsonl(p)],
                             ["firing", "resolved"])
            if os.name == "posix":
                self.assertEqual(p.stat().st_mode & 0o777, 0o600)

    def test_reject_remote_endpoint_before_starting_process(self):
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp) / "events"
            with self.assertRaisesRegex(ValueError, "loopback"):
                supervise(url="http://example.com:9108/metrics", events_path=p,
                          pid_log=Path(temp) / "pids", duration=1)

    def test_reject_unbounded_restart_budget(self):
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaises(ValueError):
                supervise(url="http://127.0.0.1:1/metrics",
                          events_path=Path(temp) / "events",
                          pid_log=Path(temp) / "pids", duration=1, max_crashes=101)

    def test_real_sigkill_restarts_watcher_and_records_alerts(self):
        if os.name != "posix":
            self.skipTest("requires POSIX SIGKILL")
        with tempfile.TemporaryDirectory(prefix="tradeloop-supervisor-") as temp:
            folder = Path(temp)
            events, pids = folder / "events.jsonl", folder / "pids.jsonl"
            command = [
                sys.executable, "-m", "monitoring.supervised_watchdog",
                "--url", "http://127.0.0.1:1/metrics",  # known-closed loopback
                "--events-path", str(events), "--pid-log", str(pids),
                "--duration", "5", "--interval", ".15",
                "--max-crashes", "2", "--restart-delay", ".1",
            ]
            parent = subprocess.Popen(command, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, text=True)
            try:
                self.assertTrue(wait_until(
                    lambda: len(read_jsonl(pids)) >= 1 and
                            any(e.get("transition") == "firing" for e in read_jsonl(events)),
                    timeout=2.5), "initial local watcher failed to record alert")
                initial_pid = read_jsonl(pids)[0]["pid"]
                os.kill(initial_pid, signal.SIGKILL)
                self.assertTrue(wait_until(
                    lambda: len([x for x in read_jsonl(pids)
                                 if x["kind"] == "watchdog_started"]) >= 2,
                    timeout=2.5), "supervisor did not restart killed child")
                children = [x for x in read_jsonl(pids) if x["kind"] == "watchdog_started"]
                self.assertNotEqual(children[0]["pid"], children[1]["pid"])
                self.assertTrue(wait_until(
                    lambda: len([e for e in read_jsonl(events)
                                 if e.get("transition") == "firing"]) >= 2,
                    timeout=1.5), "restarted watcher did not regain alert detection")
                stdout, stderr = parent.communicate(timeout=9)
                self.assertEqual(parent.returncode, 0, stderr)
                report = json.loads(stdout.splitlines()[-1])
                self.assertEqual(report["crash_restarts"], 1)
                self.assertFalse(report["remote_notification_delivery_proven"])
                self.assertFalse(report["host_high_availability_proven"])
            finally:
                if parent.poll() is None:
                    parent.terminate()
                    try:
                        parent.communicate(timeout=3)
                    except subprocess.TimeoutExpired:
                        parent.kill()
                        parent.communicate(timeout=3)


if __name__ == "__main__":
    unittest.main()
