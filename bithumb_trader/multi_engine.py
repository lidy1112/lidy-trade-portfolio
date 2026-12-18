from __future__ import annotations
import json,time,os
from datetime import datetime,timedelta,timezone
from upbit_trader.strategy import ema,rsi

MIN_TRADE_VALUE=5_000; MIN_DAY_VOLUME=5_000_000_000; MAX_SPREAD=.003
MAX_WEIGHT=.50; MAX_POSITIONS=2; COOLDOWN_MINUTES=60; LOSS_PAUSE_MINUTES=120

def ema_series(values,period):
    out=[];value=values[0];k=2/(period+1)
    for item in values:value=item*k+value*(1-k);out.append(value)
    return out

def macd(values):
    fast=ema_series(values,12);slow=ema_series(values,26);line=[a-b for a,b in zip(fast,slow)];sig=ema_series(line,9);return line,sig,[a-b for a,b in zip(line,sig)]

def scalp_setup(candles):
    rows=list(reversed(candles));closes=[float(x['trade_price']) for x in rows];opens=[float(x['opening_price']) for x in rows];lows=[float(x['low_price']) for x in rows];volumes=[float(x['candle_acc_trade_volume']) for x in rows]
    if len(rows)<35:return False,{}
    e9,e21=ema(closes[-20:],9),ema(closes[-30:],21);r_now=rsi(closes,14);r_prev=rsi(closes[:-1],14);ml,ms,mh=macd(closes)
    bullish=closes[-1]>opens[-1];body=closes[-1]-opens[-1];avg_body=sum(abs(closes[i]-opens[i]) for i in range(-21,-1))/20;volume_ratio=volumes[-1]/(sum(volumes[-21:-1])/20 or 1)
    typical=[(float(x['high_price'])+float(x['low_price'])+float(x['trade_price']))/3 for x in rows];vwap=sum(p*v for p,v in zip(typical[-30:],volumes[-30:]))/(sum(volumes[-30:]) or 1);recent_low=min(lows[-20:]);near_support=abs(closes[-1]-vwap)/vwap<=.01 or closes[-1]<=recent_low*1.02
    macd_confirm=ml[-1]>ms[-1] and mh[-1]>0 and mh[-1]>=mh[-2];pullback=closes[-1]>=e9*.995 and closes[-1]<=e9*1.01
    approved=e9>e21 and 42<=r_now<=60 and r_now>r_prev and macd_confirm and bullish and volume_ratio>=1.1 and pullback
    return approved,{'price':closes[-1],'ema9':e9,'ema21':e21,'rsi':r_now,'rsi_rising':r_now>r_prev,'macd':ml[-1],'macd_signal':ms[-1],'macd_hist':mh[-1],'bullish':bullish,'body_ratio':body/(avg_body or 1),'volume_ratio':volume_ratio,'vwap':vwap,'near_support':near_support}

class MultiMarketEngine:
    def __init__(self,config,client,store,max_positions=MAX_POSITIONS,shortlist=20):
        self.c,self.client,self.store,self.max_positions,self.shortlist=config,client,store,max_positions,shortlist; s=store.schema; cur=store.db.cursor()
        cur.execute(f'''CREATE TABLE IF NOT EXISTS "{s}".live_positions(market text PRIMARY KEY,volume numeric NOT NULL,entry numeric NOT NULL,peak numeric NOT NULL,opened_at timestamptz NOT NULL DEFAULT now(),order_id text,fee numeric NOT NULL DEFAULT 0)''')
        cur.execute(f'ALTER TABLE "{s}".live_positions ADD COLUMN IF NOT EXISTS fee numeric NOT NULL DEFAULT 0')
        cur.execute(f'''CREATE TABLE IF NOT EXISTS "{s}".strategy_runtime(id smallint PRIMARY KEY CHECK(id=1),day date NOT NULL,day_start_equity numeric NOT NULL,consecutive_stops int NOT NULL DEFAULT 0,pause_until timestamptz)''')
        cur.execute(f'''CREATE TABLE IF NOT EXISTS "{s}".cooldowns(market text PRIMARY KEY,until_at timestamptz NOT NULL,reason text NOT NULL)''')
        cur.execute(f'''CREATE TABLE IF NOT EXISTS "{s}".market_scans(time timestamptz NOT NULL DEFAULT now(),market text NOT NULL,price numeric,score numeric,signal text,metrics jsonb NOT NULL DEFAULT '{{}}'::jsonb)''')
        cur.execute(f'''CREATE TABLE IF NOT EXISTS "{s}".engine_runtime(id smallint PRIMARY KEY CHECK(id=1),last_seen timestamptz NOT NULL DEFAULT now())''')
        cur.execute(f'''INSERT INTO "{s}".engine_runtime(id,last_seen) VALUES(1,now()) ON CONFLICT(id) DO UPDATE SET last_seen=excluded.last_seen''')
        equity=self._account_equity(); cur.execute(f'''INSERT INTO "{s}".strategy_runtime(id,day,day_start_equity) VALUES(1,CURRENT_DATE,%s) ON CONFLICT(id) DO NOTHING''',(equity,)); store.db.commit();cur.close()
    def universe(self): return [m['market'] for m in self.client.markets() if m.get('market','').startswith('KRW-') and m.get('market_warning','NONE')=='NONE']
    def positions(self):
        cur=self.store.db.cursor();cur.execute(f'SELECT market,volume,entry,peak,opened_at,order_id,fee FROM "{self.store.schema}".live_positions');rows=cur.fetchall();cur.close();keys=('market','volume','entry','peak','opened_at','order_id','fee');return [dict(zip(keys,r)) for r in rows]
    def tick(self):
        accounts=self.client.accounts(); markets=self.universe(); tickers=self.client.tickers(markets); by={x['market']:x for x in tickers}; equity=self._equity(accounts,{m:float(x['trade_price']) for m,x in by.items()}); runtime=self._runtime(equity); now=datetime.now(timezone.utc)
        no_halt_today=self.c.disable_halts or os.getenv('BITHUMB_DISABLE_HALTS_DATE','')==now.astimezone().date().isoformat()
        halted=False if no_halt_today else equity<=float(runtime['day_start_equity'])*.98 or bool(runtime['pause_until'] and runtime['pause_until']>now); actions=[]; balances={f"KRW-{x['currency']}":float(x.get('balance') or 0) for x in accounts}
        actions.extend(self._sync_manual_holdings(accounts,by))
        for p in self.positions():
            if p['market'] not in by: continue
            price=float(by[p['market']]['trade_price']);entry=float(p['entry']);peak=max(float(p['peak']),price);reason=self._exit_reason(p['market'],price,entry,peak)
            if not reason:self._peak(p['market'],peak);continue
            volume=balances.get(p['market'],float(p['volume']))*.999
            if volume*price<MIN_TRADE_VALUE:self._close(p['market']);actions.append({'market':p['market'],'action':'dust'});continue
            try:
                raw=self.client.market_sell(p['market'],volume) if self.c.mode=='live' else {}
                fill=self._fill(raw,price,volume)
            except Exception as exc:
                actions.append({'market':p['market'],'action':'sell_rejected','reason':reason,'error':str(exc)})
                continue
            self._close(p['market']);pnl=(fill['price']-entry)*fill['volume']-fill['fee']-float(p['fee']);self.store.trade('sell',fill['price'],fill['volume'],reason,pnl,raw)
            self._after_exit(p['market'],reason,now,no_halt_today);actions.append({'market':p['market'],'action':'sell','reason':reason,'pnl':pnl})
        positions=self.positions();slots=max(0,self.max_positions-len(positions));held={p['market'] for p in positions};cool=self._cooldowns(now)
        ranked=sorted((x for x in tickers if x['market'] not in held|cool and .005<=float(x.get('signed_change_rate') or 0)<=.05 and float(x.get('acc_trade_price_24h') or 0)>=MIN_DAY_VOLUME),key=self._score,reverse=True)[:self.shortlist]
        spreads=self._spreads([x['market'] for x in ranked]);scans=[];candidates=[]
        for row in ranked:
            m=row['market']; five=self.client.candles(m,80,5);setup5,metrics=scalp_setup(five);one=self.client.candles(m,40,1);one_rows=list(reversed(one));one_closes=[float(x['trade_price']) for x in one_rows];one_bullish=float(one_rows[-1]['trade_price'])>float(one_rows[-1]['opening_price']);one_timing=len(one_closes)>=21 and ema(one_closes[-15:],9)>ema(one_closes[-25:],21) and one_bullish;metrics.update(timing_1m=one_timing,spread=spreads.get(m,1));score=self._score(row);approved=setup5 and one_timing and spreads.get(m,1)<=MAX_SPREAD;scans.append((m,'buy' if approved else 'hold',score,metrics))
            if approved:candidates.append((m,score,metrics))
        if not halted and slots and candidates:
            krw=float(next((x.get('balance',0) for x in accounts if x.get('currency')=='KRW'),0));cap=equity*MAX_WEIGHT;selected=sorted(candidates,key=lambda x:x[1],reverse=True)[:slots];total=sum(x[1] for x in selected);per_order=min(cap,krw*.99/max(len(selected),1))
            for m,score,metrics in selected:
                amount=int(per_order)
                if amount<MIN_TRADE_VALUE:continue
                try:
                    raw=self.client.market_buy(m,amount) if self.c.mode=='live' else {}
                    fill=self._fill(raw,float(metrics['price']),amount*(1-.0005)/float(metrics['price']))
                except Exception as exc:
                    actions.append({'market':m,'action':'buy_rejected','amount':amount,'error':str(exc)})
                    continue
                self._open(m,fill['volume'],fill['price'],raw.get('order_id') or raw.get('uuid'),fill['fee']);self.store.trade('buy',fill['price'],fill['volume'],f'guarded_signal:{score/total:.6f}',raw=raw);actions.append({'market':m,'action':'buy','amount':amount});krw-=amount
        self._scans(scans);self._heartbeat();return {'mode':self.c.mode,'universe':len(markets),'shortlist':len(ranked),'positions':len(self.positions()),'equity':equity,'daily_loss_pct':(equity/float(runtime['day_start_equity'])-1)*100,'halted':halted,'pause_until':runtime['pause_until'],'actions':actions,'time':now.isoformat()}
    def _score(self,x):return float(x.get('signed_change_rate') or 0)*(float(x.get('acc_trade_price_24h') or 0)**.25)
    def _exit_reason(self,market,price,entry,peak):
        if price<=entry*.993:return 'stop_loss'
        five=self.client.candles(market,50,5);closes=[float(x['trade_price']) for x in reversed(five)];r_now=rsi(closes,14);trend=ema(closes[-15:],9)>ema(closes[-25:],21)
        if not trend:return 'ema_cross_down'
        gain=price/entry-1 if entry else 0
        peak_gain=peak/entry-1 if entry else 0
        if peak_gain>=.006 and price<=entry*1.001:return 'breakeven_stop'
        if peak_gain>=.01 and price<=peak*.994:return 'trailing_stop'
        if gain>=.018 and r_now>=65:return 'take_profit'
        return ''
    def _sync_manual_holdings(self,accounts,prices):
        tracked={p['market'] for p in self.positions()}; actions=[]
        for row in accounts:
            if row.get('currency')=='KRW':continue
            market=f"KRW-{row.get('currency')}"; quantity=float(row.get('balance') or 0); ticker=prices.get(market)
            if market in tracked or not ticker or quantity*float(ticker['trade_price'])<MIN_TRADE_VALUE:continue
            current=float(ticker['trade_price']); entry=float(row.get('avg_buy_price') or 0) or current
            self._open(market,quantity,entry,None,0);tracked.add(market);actions.append({'market':market,'action':'protect_manual','entry':entry})
        return actions
    def _account_equity(self):
        a=self.client.accounts();ms={m['market'] for m in self.client.markets()};codes=[f"KRW-{x['currency']}" for x in a if x.get('currency')!='KRW' and f"KRW-{x['currency']}" in ms and float(x.get('balance') or 0)>0];p={x['market']:float(x['trade_price']) for x in self.client.tickers(codes)};return self._equity(a,p)
    def _equity(self,a,p):return sum((float(x.get('balance') or 0)+float(x.get('locked') or 0))*(1 if x['currency']=='KRW' else p.get(f"KRW-{x['currency']}",0)) for x in a)
    def _runtime(self,equity):
        cur=self.store.db.cursor();cur.execute(f'SELECT day,day_start_equity,consecutive_stops,pause_until FROM "{self.store.schema}".strategy_runtime WHERE id=1');r=cur.fetchone();
        if r[0]!=datetime.now().date():cur.execute(f'UPDATE "{self.store.schema}".strategy_runtime SET day=CURRENT_DATE,day_start_equity=%s,consecutive_stops=0,pause_until=NULL WHERE id=1',(equity,));self.store.db.commit();r=(datetime.now().date(),equity,0,None)
        cur.close();return dict(zip(('day','day_start_equity','consecutive_stops','pause_until'),r))
    def _spreads(self,markets):
        rows=self.client.orderbook(markets) if markets else [];out={}
        for x in rows:
            u=x.get('orderbook_units',[{}])[0];bid=float(u.get('bid_price') or 0);ask=float(u.get('ask_price') or 0);out[x['market']]=(ask-bid)/((ask+bid)/2) if ask and bid else 1
        return out
    def _fill(self,raw,fallback_price,fallback_volume):
        detail=raw;oid=raw.get('order_id') or raw.get('uuid')
        if oid:
            for _ in range(3):
                try:detail=self.client.order(oid);execv=float(detail.get('executed_volume') or 0)
                except Exception:execv=0
                if execv:break
                time.sleep(.3)
        volume=float(detail.get('executed_volume') or fallback_volume);funds=float(detail.get('executed_funds') or 0);price=funds/volume if funds and volume else fallback_price;return {'price':price,'volume':volume,'fee':float(detail.get('paid_fee') or 0)}
    def _after_exit(self,m,reason,now,no_halt_today=False):
        cur=self.store.db.cursor()
        if reason=='stop_loss':
            cur.execute(f'INSERT INTO "{self.store.schema}".cooldowns VALUES(%s,%s,%s) ON CONFLICT(market) DO UPDATE SET until_at=excluded.until_at,reason=excluded.reason',(m,now+timedelta(minutes=COOLDOWN_MINUTES),reason));cur.execute(f'UPDATE "{self.store.schema}".strategy_runtime SET consecutive_stops=consecutive_stops+1 WHERE id=1')
            if not no_halt_today:cur.execute(f'UPDATE "{self.store.schema}".strategy_runtime SET pause_until=%s,consecutive_stops=0 WHERE id=1 AND consecutive_stops>=3',(now+timedelta(minutes=LOSS_PAUSE_MINUTES),))
        else:cur.execute(f'UPDATE "{self.store.schema}".strategy_runtime SET consecutive_stops=0 WHERE id=1')
        self.store.db.commit();cur.close()
    def _cooldowns(self,now):
        cur=self.store.db.cursor();cur.execute(f'DELETE FROM "{self.store.schema}".cooldowns WHERE until_at<=%s',(now,));cur.execute(f'SELECT market FROM "{self.store.schema}".cooldowns');r={x[0] for x in cur.fetchall()};self.store.db.commit();cur.close();return r
    def _open(self,m,v,p,oid,fee):cur=self.store.db.cursor();cur.execute(f'INSERT INTO "{self.store.schema}".live_positions(market,volume,entry,peak,order_id,fee) VALUES(%s,%s,%s,%s,%s,%s)',(m,v,p,p,oid,fee));self.store.db.commit();cur.close()
    def _close(self,m):cur=self.store.db.cursor();cur.execute(f'DELETE FROM "{self.store.schema}".live_positions WHERE market=%s',(m,));self.store.db.commit();cur.close()
    def _peak(self,m,p):cur=self.store.db.cursor();cur.execute(f'UPDATE "{self.store.schema}".live_positions SET peak=%s WHERE market=%s',(p,m));self.store.db.commit();cur.close()
    def _scans(self,rows):
        cur=self.store.db.cursor()
        for m,a,s,x in rows:cur.execute(f'INSERT INTO "{self.store.schema}".market_scans(market,price,score,signal,metrics) VALUES(%s,%s,%s,%s,%s::jsonb)',(m,x.get('price'),s,a,json.dumps(x)))
        self.store.db.commit();cur.close()
    def _heartbeat(self):
        cur=self.store.db.cursor();cur.execute(f'UPDATE "{self.store.schema}".engine_runtime SET last_seen=now() WHERE id=1');self.store.db.commit();cur.close()
