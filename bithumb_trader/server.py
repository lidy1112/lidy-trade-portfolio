import argparse
from dataclasses import replace
from datetime import datetime,timezone
from upbit_trader.server import State as BaseState, handler
from http.server import HTTPServer
from .client import BithumbClient
from .config import Config
from upbit_trader.store import Store

class State(BaseState):
    def __init__(self,env_file):
        configured=Config.from_env(env_file); configured.validate(); self.all_markets=configured.market=="KRW-ALL"
        self.config=replace(configured,market="KRW-BTC") if self.all_markets else configured
        self.client=BithumbClient(self.config.access_key,self.config.secret_key); self.store=Store(self.config.database_url,self.config.starting_krw,self.config.db_schema)
        cur=self.store.db.cursor(); cur.execute(f'''CREATE TABLE IF NOT EXISTS "{self.store.schema}".equity_snapshots(
          bucket timestamptz PRIMARY KEY, equity numeric NOT NULL, cash numeric NOT NULL,
          invested numeric NOT NULL, unrealized numeric NOT NULL, holdings jsonb NOT NULL DEFAULT '[]'::jsonb)'''); self.store.db.commit(); cur.close()
    def payload(self):
        data=super().payload(); data["exchange"]="BITHUMB"
        cur=self.store.db.cursor()
        cur.execute(f'''SELECT COALESCE(
          (SELECT last_seen FROM "{self.store.schema}".engine_runtime WHERE id=1),
          (SELECT max(time) FROM "{self.store.schema}".market_scans))''')
        last_scan=cur.fetchone()[0];cur.close()
        data["engine_last_seen"]=last_scan.isoformat() if last_scan else None
        data["running"]=bool(last_scan and (datetime.now(timezone.utc)-last_scan.astimezone(timezone.utc)).total_seconds()<150)
        if self.all_markets:
            universe=[m for m in self.client.markets() if m.get("market","").startswith("KRW-") and m.get("market_warning","NONE")=="NONE"]
            data["universe_count"]=len(universe)
        accounts=self.client.accounts(); quote,base=self.config.market.split("-",1)
        by_currency={row.get("currency"):row for row in accounts}
        quote_row=by_currency.get(quote,{}) ; base_row=by_currency.get(base,{})
        quote_balance=float(quote_row.get("balance") or 0); quote_locked=float(quote_row.get("locked") or 0)
        base_balance=float(base_row.get("balance") or 0); base_locked=float(base_row.get("locked") or 0)
        actual_orders=[]
        for status in ("done","cancel","wait"):
            try: actual_orders.extend(self.client.orders(None if self.all_markets else self.config.market,status,50))
            except Exception: pass
        actual_orders.sort(key=lambda row:row.get("created_at","") or "",reverse=True)
        local_pnl={}
        for trade in self.store.trades(500):
            raw=trade.get("raw") if isinstance(trade.get("raw"),dict) else {}
            order_id=raw.get("order_id") or raw.get("uuid")
            if order_id and trade.get("side")=="sell": local_pnl[str(order_id)]=float(trade.get("pnl") or 0)
        data["account"]={"quote":quote,"quote_balance":quote_balance,"quote_locked":quote_locked,"base":base,
            "base_balance":base_balance,"base_locked":base_locked,"base_avg_buy_price":float(base_row.get("avg_buy_price") or 0),
            "total_value":quote_balance+quote_locked+(base_balance+base_locked)*data["price"]}
        data["actual_orders"]=actual_orders[:100]
        if self.config.mode=="live":
            data["equity"]=data["account"]["total_value"]; data["state"]["volume"]=base_balance
            data["state"]["entry"]=data["account"]["base_avg_buy_price"]
            data["unrealized"]=base_balance*(data["price"]-data["account"]["base_avg_buy_price"]) if base_balance else 0
            data["day_pnl"]=data["equity"]-data["state"]["day_start"]
            data["day_return"]=data["day_pnl"]/data["state"]["day_start"]*100 if data["state"]["day_start"] else 0
            data["trades"]=[{"time":row.get("created_at"),"side":"buy" if row.get("side")=="bid" else "sell",
                "price":float(row.get("price") or 0) or (float(row.get("executed_funds") or 0)/(float(row.get("executed_volume") or 0) or 1)),
                "volume":float(row.get("executed_volume") or row.get("volume") or 0),
                "reason":f"{row.get('market') or '-'} · {row.get('state') or '-'}",
                "pnl":local_pnl.get(str(row.get("uuid") or row.get("order_id")),0),
                "market":row.get("market"),"order_id":row.get("uuid") or row.get("order_id")} for row in actual_orders[:100]]
        if self.all_markets:
            held=[row for row in accounts if row.get("currency")!="KRW" and float(row.get("balance") or 0)+float(row.get("locked") or 0)>0]
            valid={m["market"] for m in universe}; market_codes=[f"KRW-{row['currency']}" for row in held if f"KRW-{row['currency']}" in valid]
            prices={row["market"]:float(row["trade_price"]) for row in self.client.tickers(market_codes)} if market_codes else {}
            holdings=[]; invested=0.0; cost=0.0
            for row in held:
                qty=float(row.get("balance") or 0)+float(row.get("locked") or 0); avg=float(row.get("avg_buy_price") or 0); price=prices.get(f"KRW-{row['currency']}",0); value=qty*price
                holdings.append({"currency":row["currency"],"quantity":qty,"price":price,"value":value,"avg_buy_price":avg}); invested+=value; cost+=qty*avg
            cash=float(by_currency.get("KRW",{}).get("balance") or 0)+float(by_currency.get("KRW",{}).get("locked") or 0); equity=cash+invested; unrealized=invested-cost
            cur=self.store.db.cursor(); cur.execute(f'''INSERT INTO "{self.store.schema}".equity_snapshots(bucket,equity,cash,invested,unrealized,holdings)
              VALUES(date_trunc('minute',now()),%s,%s,%s,%s,%s::jsonb) ON CONFLICT(bucket) DO UPDATE SET equity=excluded.equity,cash=excluded.cash,invested=excluded.invested,unrealized=excluded.unrealized,holdings=excluded.holdings''',(equity,cash,invested,unrealized,__import__('json').dumps(holdings)))
            cur.execute(f'SELECT bucket,equity FROM "{self.store.schema}".equity_snapshots ORDER BY bucket DESC LIMIT 1440'); history=list(reversed(cur.fetchall())); self.store.db.commit(); cur.close()
            chart=[{"time":row[0].isoformat(),"open":float(row[1]),"high":float(row[1]),"low":float(row[1]),"close":float(row[1]),"volume":0} for row in history]
            if len(chart)==1: chart.insert(0,{**chart[0],"time":"start"})
            data.update(market="내 자산",price=equity,equity=equity,unrealized=unrealized,holdings=holdings,candles=chart)
            data["state"]["volume"]=len(holdings); data["day_pnl"]=equity-data["state"]["day_start"]; data["day_return"]=data["day_pnl"]/data["state"]["day_start"]*100
        return data

def main(argv=None):
    p=argparse.ArgumentParser(); p.add_argument("--host",default="127.0.0.1"); p.add_argument("--port",type=int,default=8780); p.add_argument("--env-file",default=".env.bithumb"); a=p.parse_args(); server=HTTPServer((a.host,a.port),handler(State(a.env_file))); print(f"Bithumb Scalper UI running at http://{a.host}:{a.port}")
    try: server.serve_forever()
    except KeyboardInterrupt: pass
    finally: server.server_close()
if __name__=="__main__": main()
