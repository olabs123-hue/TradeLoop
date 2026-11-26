"""Opt-in transaction-fenced *local SQLite* persistent matching execution.

A SQLite BEGIN IMMEDIATE transaction serializes the authoritative writer(s).
Inside that write transaction a private warm C++ engine is synchronized to the
transaction's committed-command prefix, then given exactly one speculative
command. On successful COMMIT, its state agrees with committed commands.
On ANY rollback / failed commit, the private engine is killed and discarded.
A new process always reconstructs state from database commands.

This is not distributed fencing, remote-engine safety, PG-primary integration,
or a production transaction protocol. No other process can send commands to
the private worker; the original Exchange remains the default.
"""
from __future__ import annotations

from contextlib import contextmanager
import threading

from .core import Exchange, TradingError
from .matcher_mirror import CommittedMatcherMirror, MirrorError


class FencedSQLiteExchange(Exchange):
    """SQLite transaction/connection lock fences the private matcher lifetime."""

    def __init__(self, path, matching_binary=None):
        self._matcher_lock = threading.RLock()
        self._warm = None
        super().__init__(path, matching_binary)
        self._warm = CommittedMatcherMirror(self.path, self.binary)

    @contextmanager
    def tx(self):
        # Serialize callers sharing this object, including its warm process.
        # Other processes still serialize through SQLite BEGIN IMMEDIATE.
        with self._matcher_lock:
            try:
                with super().tx() as db:
                    yield db
            except BaseException:
                # Reset even if COMMIT fails. The next call must replay only
                # authoritative commands, not a speculatively advanced book.
                self._invalidate()
                raise

    def _invalidate(self):
        if self._warm is not None:
            with self._warm._lock:
                self._warm._stop()
                self._warm._commands = []
                self._warm._results = []

    def close(self):
        with self._matcher_lock:
            self._invalidate()

    def _matching_rows(self, db, command):
        previous = self.rows(db, "SELECT * FROM commands ORDER BY seq")
        # In a new-order transaction, admission has already inserted the
        # provisional command; exclude it from the authoritative prefix.
        if command["kind"] == "N":
            if not previous:
                raise TradingError("missing provisional order command", 503)
            candidate = previous[-1]
            if (candidate["kind"] != "N"
                    or candidate["order_id"] != command["order_id"]
                    or candidate["side"] != command["side"]
                    or candidate["price"] != command["price"]
                    or candidate["quantity"] != command["quantity"]):
                raise TradingError("provisional command mismatch", 503)
            previous.pop()
        if len(previous) > 3000:
            raise TradingError("demo journal limit reached", 503)

        def row(x):
            return (x["seq"], x["kind"], x["order_id"],
                    x["side"], x["price"], x["quantity"])

        committed = [row(x) for x in previous]
        for sequence, item in enumerate(committed, 1):
            if item[0] != sequence:
                raise TradingError("noncontiguous committed matcher history", 503)
        pending = (
            len(committed) + 1, command["kind"], command["order_id"],
            command.get("side"), command.get("price"), command.get("quantity"),
        )
        return committed, pending

    def matcher(self, db, command):
        # Called only within the parent Exchange's authoritative write tx.
        # The warm matcher can see uncommitted work ONLY from this private
        # call; failures dispose of that speculative process in tx().
        with self._matcher_lock:
            committed, provisional = self._matching_rows(db, command)
            worker = self._warm
            if worker is None:
                raise TradingError("fenced matcher not initialized", 503)
            try:
                with worker._lock:
                    # Restore from history if another process changed the DB,
                    # a backup was restored, or the worker died.
                    stale = (worker._proc is None
                             or worker._proc.poll() is not None
                             or len(worker._commands) > len(committed)
                             or worker._commands !=
                             committed[:len(worker._commands)])
                    if stale:
                        worker._replay(committed)
                    else:
                        for item in committed[len(worker._commands):]:
                            result = worker._apply(item)
                            worker._commands.append(item)
                            worker._results.append(result)

                    result = worker._apply(provisional)
                    worker._commands.append(provisional)
                    worker._results.append(result)
                    return result
            except (MirrorError, OSError, ValueError, BrokenPipeError) as exc:
                self._invalidate()
                raise TradingError(
                    "fenced matcher unavailable; transaction rolled back", 503
                ) from exc

    def matcher_health(self):
        with self._matcher_lock:
            worker = self._warm
            return {
                "persistent": True,
                "sqlite_only": True,
                "committed_or_speculative_commands":len(worker._commands),
                "worker_alive":worker._proc is not None and worker._proc.poll() is None,
                "private_transaction_fencing":True,
            }
