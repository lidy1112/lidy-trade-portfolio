import json
from datetime import datetime, timezone
from urllib.parse import urlparse

import pg8000.dbapi


class Store:
    """Persistent bot state in an isolated schema of the existing PostgreSQL DB."""
    def __init__(self, database_url: str, starting_krw: float, schema: str = "upbit"):
        parsed = urlparse(database_url)
        self.db = pg8000.dbapi.connect(user=parsed.username, password=parsed.password,
            host=parsed.hostname, port=parsed.port or 5432, database=parsed.path.lstrip("/"))
        self.schema = schema
        cur = self.db.cursor()
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        cur.execute(f'''CREATE TABLE IF NOT EXISTS "{schema}".bot_state(
            id smallint PRIMARY KEY CHECK(id=1), cash numeric NOT NULL, volume numeric NOT NULL,
            entry numeric NOT NULL, peak numeric NOT NULL, day date NOT NULL, day_start numeric NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT now())''')
        cur.execute(f'''CREATE TABLE IF NOT EXISTS "{schema}".trades(
            id bigserial PRIMARY KEY, time timestamptz NOT NULL, side text NOT NULL,
            price numeric NOT NULL, volume numeric NOT NULL, reason text NOT NULL,
            pnl numeric NOT NULL DEFAULT 0, raw jsonb NOT NULL DEFAULT '{{}}'::jsonb)''')
        cur.execute(f'''INSERT INTO "{schema}".bot_state(id,cash,volume,entry,peak,day,day_start)
            VALUES(1,%s,0,0,0,CURRENT_DATE,%s) ON CONFLICT(id) DO NOTHING''', (starting_krw, starting_krw))
        self.db.commit(); cur.close()

    def state(self):
        cur=self.db.cursor(); cur.execute(f'SELECT cash,volume,entry,peak,day,day_start FROM "{self.schema}".bot_state WHERE id=1')
        row=cur.fetchone(); cur.close(); keys=("cash","volume","entry","peak","day","day_start")
        out=dict(zip(keys,row)); return {k: (float(v) if k not in {"day"} else v.isoformat()) for k,v in out.items()}

    def save(self, **values):
        allowed={"cash","volume","entry","peak","day","day_start"}; keys=[k for k in values if k in allowed]
        if not keys: return
        cur=self.db.cursor(); cur.execute(f'UPDATE "{self.schema}".bot_state SET '+','.join(f'"{k}"=%s' for k in keys)+',updated_at=now() WHERE id=1',[values[k] for k in keys]); self.db.commit(); cur.close()

    def trade(self, side, price, volume, reason, pnl=0, raw=None):
        cur=self.db.cursor(); cur.execute(f'''INSERT INTO "{self.schema}".trades(time,side,price,volume,reason,pnl,raw)
            VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb)''',(datetime.now(timezone.utc),side,price,volume,reason,pnl,json.dumps(raw or {},ensure_ascii=False))); self.db.commit(); cur.close()

    def trades(self, limit=100):
        cur=self.db.cursor(); cur.execute(f'SELECT id,time,side,price,volume,reason,pnl,raw FROM "{self.schema}".trades ORDER BY id DESC LIMIT %s',(limit,)); rows=cur.fetchall(); cur.close()
        keys=("id","time","side","price","volume","reason","pnl","raw"); return [dict(zip(keys,row)) for row in rows]
