"""Controlled SIGKILL at the DB transaction's pre-commit boundary.

Never invoke this with a real trading account. Intended only for CI demo tests.
"""
import sys
from .core import Exchange

def main():
    db, matcher, account, request_id = sys.argv[1:5]
    exchange=Exchange(db,matcher)
    exchange.inject_failure='process_kill_before_commit'
    exchange.place(account,request_id,'buy',102,2)
    raise RuntimeError('injected kill did not occur')

if __name__=='__main__':main()
