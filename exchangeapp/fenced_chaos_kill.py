"""One-use child for genuine precommit SIGKILL in opt-in warm SQLite mode."""
import sys
from .fenced_sqlite import FencedSQLiteExchange

if __name__=="__main__":
    if len(sys.argv)!=5:
        raise SystemExit("usage: python -m exchangeapp.fenced_chaos_kill DB MATCHER ACCOUNT KEY")
    exchange=FencedSQLiteExchange(sys.argv[1],sys.argv[2])
    exchange.inject_failure="process_kill_before_commit"
    exchange.place(sys.argv[3],sys.argv[4],"buy",102,2)
    raise SystemExit("unexpected survival")
