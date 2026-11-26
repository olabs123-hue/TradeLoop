"""Read-only persistent C++ matcher mirror for committed SQLite commands.

This sidecar intentionally NEVER participates in order admission, settlement
or broker publication. The authoritative exchange continues using its
transaction-local full replay path. Commands are read ONLY after commit.
After a worker crash, replay starts at the beginning of that committed log.
This is a correctness stepping stone, not a transactional trading worker.
"""
from __future__ import annotations

import json
import select
import sqlite3
import subprocess
import threading
from pathlib import Path


class MirrorError(RuntimeError):
    pass


class CommittedMatcherMirror:
    def __init__(self, database: str, matcher: str, timeout: float = 5.0):
        self.database = str(database)
        self.matcher = str(matcher)
        self.timeout = timeout
        if timeout <= 0 or not Path(matcher).is_file():
            raise ValueError("valid C++ matcher and positive timeout required")
        self._proc: subprocess.Popen | None = None
        self._commands: list[tuple] = []
        self._results: list[dict] = []
        self._lock = threading.RLock()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        with self._lock:
            self._stop()

    def _stop(self):
        proc, self._proc = self._proc, None
        if proc is not None:
            if proc.poll() is None:
                proc.kill()
            try:
                proc.communicate(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
            for f in (proc.stdin, proc.stdout):
                if f is not None and not f.closed:
                    f.close()

    def _start(self):
        self._stop()
        self._commands = []
        self._results = []
        self._proc = subprocess.Popen(
            [self.matcher, "--interactive"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, bufsize=1,
        )

    @staticmethod
    def _line(row: tuple):
        _, kind, oid, side, price, quantity = row
        if kind == "C":
            return f"C {oid}"
        if kind == "N" and side in ("B", "S") and price and quantity:
            return f"N {oid} {side} {price} {quantity}"
        raise MirrorError("invalid committed matcher command")

    def _apply(self, row: tuple):
        proc = self._proc
        if proc is None or proc.poll() is not None or proc.stdin is None or proc.stdout is None:
            raise MirrorError("matching worker unavailable")
        try:
            proc.stdin.write(self._line(row) + "\n")
            proc.stdin.flush()
            ready, _, _ = select.select([proc.stdout.fileno()], [], [], self.timeout)
            if not ready:
                raise MirrorError("persistent matcher did not respond")
            line = proc.stdout.readline()
            if not line:
                raise MirrorError("matching worker closed output")
            result = json.loads(line)
            if not isinstance(result, dict):
                raise MirrorError("invalid matching worker reply")
            expected = "accepted" if row[1] == "N" else "canceled"
            if type(result.get(expected)) is not bool:
                raise MirrorError("unexpected matching worker reply")
            return result
        except (BrokenPipeError, OSError, json.JSONDecodeError) as exc:
            raise MirrorError("matching worker protocol error") from exc

    def _read_committed(self):
        # A single SQLite SELECT is a consistent snapshot of committed rows.
        with sqlite3.connect(self.database, timeout=5) as db:
            rows = db.execute(
                "SELECT seq,kind,order_id,side,price,quantity "
                "FROM commands ORDER BY seq"
            ).fetchall()
        for expected, row in enumerate(rows, 1):
            if row[0] != expected:
                raise MirrorError("committed sequence is not contiguous")
        return rows

    def _replay(self, rows):
        self._start()
        for row in rows:
            response = self._apply(row)
            self._commands.append(row)
            self._results.append(response)

    def sync(self):
        """Return mirror state after observing committed database rows.

        A mismatch or dead process triggers a complete rebuild. If recovery
        fails, raise and keep the mirror stopped; the ledger is not affected.
        """
        with self._lock:
            rows = self._read_committed()
            try:
                stale = (self._proc is None or self._proc.poll() is not None
                         or rows[:len(self._commands)] != self._commands
                         or len(rows) < len(self._commands))
                if stale:
                    self._replay(rows)
                else:
                    for row in rows[len(self._commands):]:
                        result = self._apply(row)
                        self._commands.append(row)
                        self._results.append(result)
            except Exception as exc:
                self._stop()
                self._commands = []
                self._results = []
                raise MirrorError("committed matcher mirror recovery failed") from exc
            return {
                "committed_commands": len(self._commands),
                "worker_pid": self._proc.pid,
                "last_result": self._results[-1] if self._results else None,
                "sidecar_only": True,
            }

    def results(self):
        with self._lock:
            return list(self._results)
