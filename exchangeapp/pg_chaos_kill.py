"""SIGKILL child after PostgreSQL trade write but BEFORE transaction commit."""
import os
import sys
from .pg_core import PostgresExchange
if __name__=='__main__':
    if len(sys.argv)!=4:
        sys.exit('usage: python -m exchangeapp.pg_chaos_kill DSN MATCHER REQUEST_KEY')
    x=PostgresExchange(sys.argv[1],sys.argv[2])
    x.inject_failure='process_kill_before_commit'
    x.place('PrimaryBuyer',sys.argv[3],'buy',103,1)
    sys.exit('unexpectedly survived injected SIGKILL')
