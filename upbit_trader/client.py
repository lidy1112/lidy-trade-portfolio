from __future__ import annotations

import hashlib, uuid
from urllib.parse import urlencode, unquote
import jwt, requests


class UpbitError(RuntimeError): pass


class UpbitClient:
    base_url = "https://api.upbit.com"
    def __init__(self, access_key: str = "", secret_key: str = "", timeout: int = 10):
        self.access_key, self.secret_key, self.timeout = access_key, secret_key, timeout

    def _request(self, method: str, path: str, params: dict | None = None, private: bool = False):
        params = {k: str(v) for k, v in (params or {}).items() if v is not None}
        headers = {"Accept": "application/json"}
        if private:
            payload = {"access_key": self.access_key, "nonce": str(uuid.uuid4())}
            if params:
                query = unquote(urlencode(params, doseq=True))
                payload.update(query_hash=hashlib.sha512(query.encode()).hexdigest(), query_hash_alg="SHA512")
            headers["Authorization"] = f"Bearer {jwt.encode(payload, self.secret_key, algorithm='HS512')}"
        try:
            r = requests.request(method, self.base_url + path, params=params if method == "GET" else None,
                                 json=params if method != "GET" else None, headers=headers, timeout=self.timeout)
            r.raise_for_status(); return r.json()
        except requests.RequestException as e:
            detail = getattr(e.response, "text", "") if getattr(e, "response", None) else str(e)
            raise UpbitError(detail) from e

    def candles(self, market: str, count: int = 200): return self._request("GET", "/v1/candles/minutes/1", {"market": market, "count": count})
    def ticker(self, market: str): return self._request("GET", "/v1/ticker", {"markets": market})[0]
    def accounts(self): return self._request("GET", "/v1/accounts", private=True)
    def market_buy(self, market: str, krw: float): return self._request("POST", "/v1/orders", {"market": market,"side":"bid","ord_type":"price","price":f"{krw:.0f}"}, True)
    def market_sell(self, market: str, volume: float): return self._request("POST", "/v1/orders", {"market":market,"side":"ask","ord_type":"market","volume":f"{volume:.12f}"}, True)
