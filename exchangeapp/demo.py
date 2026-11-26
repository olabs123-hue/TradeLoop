"""Create two sample users with fictional balances for the local terminal."""
import sys
from .core import Exchange, TradingError

def main():
    exchange=Exchange(sys.argv[1] if len(sys.argv)>1 else 'tradeloop-demo.sqlite3')
    for account,cash,units in [('Alice',20000,0),('Bob',2000,100)]:
        try:exchange.seed(account,cash,units)
        except TradingError as ex:
            if 'already exists' not in str(ex):raise
    print('Demo ready: Alice cash 20,000; Bob cash 2,000 + 100 asset units')
    print('Start API: uvicorn exchangeapp.api:app --host 127.0.0.1 --port 8000')

if __name__=='__main__':main()
