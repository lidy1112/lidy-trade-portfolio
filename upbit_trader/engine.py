from __future__ import annotations
from datetime import date
from .strategy import signal

FEE=.0005
class Engine:
    def __init__(self, config, client, store): self.c,self.client,self.store=config,client,store
    def tick(self):
        s=self.store.state(); candles=self.client.candles(self.c.market); action,m=signal(candles); price=m.get("price",float(candles[0]["trade_price"])); today=date.today().isoformat()
        if s["day"] != today: self.store.save(day=today,day_start=s["cash"]+s["volume"]*price); s=self.store.state()
        equity=s["cash"]+s["volume"]*price; halted=not self.c.disable_halts and equity <= s["day_start"]*(1-self.c.daily_loss_limit)
        if s["volume"] > 0:
            peak=max(s["peak"],price); self.store.save(peak=peak)
            reason = "stop_loss" if price <= s["entry"]*(1-self.c.stop_loss) else "take_profit" if price >= s["entry"]*(1+self.c.take_profit) else "trailing_stop" if price <= peak*(1-self.c.trailing_stop) else ""
            if reason: self._sell(price,s,reason); action="sell"
        elif action=="buy" and not halted and s["cash"] >= self.c.order_krw: self._buy(price,s); action="buy"
        return {"mode":self.c.mode,"market":self.c.market,"action":action,"halted":halted,"equity":equity,"state":self.store.state(),"metrics":m}
    def _buy(self,price,s):
        raw=self.client.market_buy(self.c.market,self.c.order_krw) if self.c.mode=="live" else {}; volume=self.c.order_krw*(1-FEE)/price
        self.store.save(cash=s["cash"]-self.c.order_krw,volume=volume,entry=price,peak=price); self.store.trade("buy",price,volume,"signal",raw=raw)
    def _sell(self,price,s,reason):
        raw=self.client.market_sell(self.c.market,s["volume"]) if self.c.mode=="live" else {}; proceeds=s["volume"]*price*(1-FEE); pnl=proceeds-s["volume"]*s["entry"]/(1-FEE)
        self.store.save(cash=s["cash"]+proceeds,volume=0,entry=0,peak=0); self.store.trade("sell",price,s["volume"],reason,pnl,raw)
