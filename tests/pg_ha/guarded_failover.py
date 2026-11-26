"""FAIL-CLOSED automation lab for PostgreSQL standby promotion.

For disposable GitHub Actions and local Docker Compose only. It MUST NOT be
used for production or an HA claim. This controller can explicitly fence and
remove a Docker Compose primary, but has no external witness/quorum or STONITH.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

from tests.postgres_standby_drill import PRIMARY, STANDBY, EVIDENCE, connect, snapshot

COMPOSE = "compose.pg-ha-lab.yml"
PRIMARY_SERVICE = "pg-ha-primary"
STANDBY_SERVICE = "pg-ha-standby"


class RefusePromotion(RuntimeError):
    pass


def docker(*args: str) -> str:
    result = subprocess.run(
        ["docker", "compose", "-f", COMPOSE, *args],
        check=True, text=True, capture_output=True, timeout=45,
    )
    return result.stdout.strip()


def primary_responding() -> bool:
    try:
        with connect(PRIMARY) as conn:
            return bool(conn.execute("SELECT NOT pg_is_in_recovery() AS writable").fetchone()["writable"])
    except Exception:
        return False


def assert_ready_for_promotion() -> None:
    # Reject the most dangerous case: primary is still known to be a writer.
    if primary_responding():
        raise RefusePromotion("Primary still serves writes: no promotion permitted")
    if not EVIDENCE.is_file():
        raise RefusePromotion("Missing baseline state; cannot verify RPO")
    expected = json.loads(EVIDENCE.read_text())
    try:
        with connect(STANDBY) as conn:
            if not conn.execute("SELECT pg_is_in_recovery() AS recovery").fetchone()["recovery"]:
                raise RefusePromotion("Standby is already promoted; do not promote twice")
        current = snapshot(STANDBY)
    except RefusePromotion:
        raise
    except Exception as exc:
        raise RefusePromotion(f"Standby not queryable: {exc}") from exc
    if current != expected:
        raise RefusePromotion("Standby not caught up to committed test data; fail closed")


def fence_primary() -> None:
    # Stop + remove container before promotion; do NOT erase old primary volume.
    # Only operates on the strictly named service from the disposable Compose file.
    docker("stop", "-t", "10", PRIMARY_SERVICE)
    docker("rm", "-f", PRIMARY_SERVICE)
    if docker("ps", "-aq", PRIMARY_SERVICE):
        raise RefusePromotion("Docker primary is not demonstrably fenced")
    if primary_responding():
        raise RefusePromotion("Old primary remains reachable after fencing")
    print("PASS: Compose primary container stopped and removed (lab fencing)")


def promote() -> None:
    docker("exec", "-T", "-u", "postgres", STANDBY_SERVICE,
           "pg_ctl", "promote", "-D", "/var/lib/postgresql/data", "-w")
    with connect(STANDBY) as conn:
        if conn.execute("SELECT pg_is_in_recovery() AS recovery").fetchone()["recovery"]:
            raise RefusePromotion("Promotion did not establish a writable new primary")
    print("PASS: standby promoted after explicit container fencing")


def run() -> None:
    if os.environ.get("TRADELOOP_DISPOSABLE_HA_LAB") != "1":
        raise RefusePromotion("Refusing to run outside explicitly enabled disposable lab")
    # Require the original primary to be genuinely unavailable. This does not
    # claim independent failure detection or a safe majority election.
    if primary_responding():
        raise RefusePromotion("Primary healthy; automatic promotion refused")
    assert_ready_for_promotion()
    fence_primary()
    # Recheck after fencing so we never promote stale or diverging test data.
    assert_ready_for_promotion()
    promote()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["auto"])
    args = parser.parse_args()
    if args.command == "auto":
        try:
            run()
        except RefusePromotion as exc:
            raise SystemExit(f"FAIL CLOSED: {exc}") from exc
