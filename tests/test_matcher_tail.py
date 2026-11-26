"""The compressed reply path must match the original C++ JSON protocol.

This exercises both N and C requests and verifies rejection of bad skip counts.
"""
import json
import subprocess
from pathlib import Path
import pytest

MATCHER=str(Path(__file__).resolve().parents[1]/"build"/"matching_session")

def run(script,*flags,check=True):
    return subprocess.run([MATCHER,*flags],input=script,text=True,
                          capture_output=True,check=check,timeout=10)

def test_new_command_matches_full_stream():
    cmds=[
        "N 1 S 100 7",
        "N 2 S 100 5",
        "N 3 B 101 9",
        "N 4 B 99 11",
        "C 4",
        "N 5 B 100 3",
        "N 6 S 98 1",
        "C 2",
    ]
    for size in range(1,len(cmds)+1):
        script="\n".join(cmds[:size])+"\n"
        legacy=[json.loads(line) for line in run(script).stdout.splitlines()]
        tail=[json.loads(line) for line in run(script,"--skip-output",str(size-1)).stdout.splitlines()]
        assert len(legacy)==size
        assert len(tail)==1
        assert tail[0]==legacy[-1]

def test_bad_skip_counts_fail_closed():
    script="N 1 S 100 1\n"
    for flags in [
        ("--skip-output","1"),
        ("--skip-output","999"),
        ("--skip-output","-1"),
        ("--skip-output","abc"),
        ("--skip-output",),
        ("--unknown","0"),
    ]:
        assert run(script,*flags,check=False).returncode!=0

def test_long_history_only_emits_one_result():
    cmds=[f"N {i} {'B' if i%2 else 'S'} {100+(i%3)} 1" for i in range(1,301)]
    script="\n".join(cmds)+"\n"
    output=run(script,"--skip-output",str(len(cmds)-1)).stdout
    assert len(output.splitlines())==1
    expected=run(script).stdout.splitlines()[-1]
    assert json.loads(output)==json.loads(expected)
