import argparse, json, time
from .client import UpbitClient
from .config import Config
from .engine import Engine
from .store import Store

def main():
    p=argparse.ArgumentParser(description="Upbit guarded scalper"); p.add_argument("--env-file",default=".env.upbit"); p.add_argument("--once",action="store_true"); a=p.parse_args()
    c=Config.from_env(a.env_file); c.validate(); e=Engine(c,UpbitClient(c.access_key,c.secret_key),Store(c.database_url,c.starting_krw,c.db_schema))
    while True:
        try: print(json.dumps(e.tick(),ensure_ascii=False,default=str))
        except Exception as ex:
            try: e.store.db.rollback()
            except Exception: pass
            print(json.dumps({"error":str(ex)},ensure_ascii=False))
        if a.once: break
        time.sleep(c.poll_seconds)
