from __future__ import annotations
import hashlib,time,uuid
from urllib.parse import urlencode,unquote
import jwt,requests

class BithumbError(RuntimeError): pass
class BithumbClient:
    base_url="https://api.bithumb.com"
    def __init__(self,access_key="",secret_key="",timeout=10): self.access_key,self.secret_key,self.timeout=access_key,secret_key,timeout
    def _request(self,method,path,params=None,private=False):
        params={k:str(v) for k,v in (params or {}).items() if v is not None}; headers={"Accept":"application/json"}
        if private:
            payload={"access_key":self.access_key,"nonce":str(uuid.uuid4()),"timestamp":int(time.time()*1000)}
            if params:
                query=unquote(urlencode(params,doseq=True)); payload.update(query_hash=hashlib.sha512(query.encode()).hexdigest(),query_hash_alg="SHA512")
            headers.update(Authorization=f"Bearer {jwt.encode(payload,self.secret_key,algorithm='HS256')}",**{"Content-Type":"application/json; charset=utf-8"})
        try:
            query_method=method in {"GET","DELETE"}
            r=requests.request(method,self.base_url+path,params=params if query_method else None,json=params if not query_method else None,headers=headers,timeout=self.timeout)
            r.raise_for_status(); return r.json()
        except requests.RequestException as e:
            response = getattr(e, "response", None)
            detail = response.text if response is not None else str(e)
            raise BithumbError(detail) from e
    def candles(self,market,count=200,unit=1): return self._request("GET",f"/v1/candles/minutes/{unit}",{"market":market,"count":count})
    def ticker(self,market): return self._request("GET","/v1/ticker",{"markets":market})[0]
    def markets(self): return self._request("GET","/v1/market/all",{"isDetails":"true"})
    def tickers(self,markets):
        rows=[]
        for start in range(0,len(markets),80):
            result=self._request("GET","/v1/ticker",{"markets":",".join(markets[start:start+80])})
            if isinstance(result,list): rows.extend(result)
        return rows
    def accounts(self): return self._request("GET","/v1/accounts",private=True)
    def orderbook(self,markets): return self._request("GET","/v1/orderbook",{"markets":",".join(markets)})
    def order(self,order_id): return self._request("GET","/v1/order",{"uuid":order_id},True)
    def orders(self,market=None,state="done",limit=100): return self._request("GET","/v1/orders",{"market":market,"state":state,"limit":limit,"order_by":"desc"},True)
    def market_buy(self,market,krw): return self._request("POST","/v2/orders",{"market":market,"side":"bid","order_type":"price","price":f"{krw:.0f}","client_order_id":f"lidy-{uuid.uuid4().hex[:24]}"},True)
    def market_sell(self,market,volume): return self._request("POST","/v2/orders",{"market":market,"side":"ask","order_type":"market","volume":f"{volume:.12f}","client_order_id":f"lidy-{uuid.uuid4().hex[:24]}"},True)
