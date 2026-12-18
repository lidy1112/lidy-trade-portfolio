import argparse,json,time
from upbit_trader.engine import Engine
from upbit_trader.store import Store
from .client import BithumbClient
from .config import Config
from .multi_engine import MultiMarketEngine

def main():
    p=argparse.ArgumentParser(description="Bithumb guarded scalper"); p.add_argument("--env-file",default=".env.bithumb"); p.add_argument("--once",action="store_true"); a=p.parse_args()
    c=Config.from_env(a.env_file); c.validate(); client=BithumbClient(c.access_key,c.secret_key); store=Store(c.database_url,c.starting_krw,c.db_schema)
    e=MultiMarketEngine(c,client,store) if c.market=="KRW-ALL" else Engine(c,client,store)
    while True:
        try: print(json.dumps(e.tick(),ensure_ascii=False,default=str))
        except Exception as ex:
            try: store.db.rollback()
            except Exception: pass
            print(json.dumps({"error":str(ex)},ensure_ascii=False))
        if a.once: break
        time.sleep(c.poll_seconds)
if __name__=="__main__": main()
