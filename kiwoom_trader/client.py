from __future__ import annotations

import json
import os
import fcntl
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

from .config import KiwoomConfig


class KiwoomError(RuntimeError):
    pass


class KiwoomClient:
    # These TRs are flow-limited by Kiwoom's mock domain.  usa20100 quote
    # requests are intentionally excluded because the collector legitimately
    # uses that TR for hundreds of symbols.
    FLOW_LIMITED_API_IDS = frozenset(
        {
            "ka00001",
            "ust20000",
            "ust20001",
            "ust20002",
            "ust20003",
            "ust21070",
            "ust21110",
            "ust31490",
            "ust21510",
        }
    )
    _FLOW_LIMITER_LOCK = threading.Lock()

    def __init__(self, config: KiwoomConfig, session: requests.Session | None = None) -> None:
        self.config = config
        self.session = session or requests.Session()

    def _cached_token(self) -> str | None:
        path = self.config.token_cache_path
        if not path.is_file():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            expires = datetime.fromisoformat(data["expires_at"])
            if expires > datetime.now(timezone.utc) + timedelta(minutes=2):
                return str(data["token"])
        except (KeyError, ValueError, OSError, json.JSONDecodeError):
            return None
        return None

    def token(self, force: bool = False) -> str:
        if not force and (cached := self._cached_token()):
            return cached
        return self._refresh_token(force=force)

    def _refresh_token(self, invalid_token: str | None = None, *, force: bool = False) -> str:
        path = self.config.token_cache_path
        path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = path.with_suffix(path.suffix + ".lock")
        with lock_path.open("a+", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            cached = self._cached_token()
            if not force and cached and (invalid_token is None or cached != invalid_token):
                return cached
            token = self._issue_token()
            temporary = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
            temporary.write_text(json.dumps(token), encoding="utf-8")
            os.chmod(temporary, 0o600)
            temporary.replace(path)
            return str(token["token"])

    def _issue_token(self) -> dict[str, str]:
        self.config.validate()
        response = self.session.post(
            f"{self.config.base_url}/oauth2/token",
            json={"grant_type": "client_credentials", "appkey": self.config.app_key, "secretkey": self.config.secret_key},
            headers={"Content-Type": "application/json;charset=UTF-8"},
            timeout=15,
        )
        data = self._response_json(response)
        token = data.get("token")
        if not token:
            raise KiwoomError(data.get("return_msg") or "Kiwoom did not return an access token")
        expires = self._parse_expiry(data.get("expires_dt"))
        return {"token": str(token), "expires_at": expires.isoformat()}

    def _throttle_flow_limited_request(self, api_id: str) -> None:
        """Serialize flow-limited Kiwoom TRs across processes."""
        if api_id.lower() not in self.FLOW_LIMITED_API_IDS:
            return
        interval = max(0.0, float(self.config.order_min_interval_seconds))
        if interval <= 0:
            return
        rate_path = self.config.order_rate_limit_file
        if not rate_path.is_absolute():
            rate_path = self.config.token_cache_path.parent / rate_path
        rate_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = rate_path.with_suffix(rate_path.suffix + ".lock")
        with self._FLOW_LIMITER_LOCK:
            with lock_path.open("a+", encoding="utf-8") as lock_file:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
                last_sent = 0.0
                try:
                    payload = json.loads(rate_path.read_text(encoding="utf-8"))
                    last_sent = float(payload.get("last_sent_at") or 0.0)
                except (OSError, ValueError, TypeError, json.JSONDecodeError):
                    last_sent = 0.0
                wait = interval - (time.time() - last_sent)
                if wait > 0:
                    time.sleep(wait)
                temporary = rate_path.with_suffix(
                    rate_path.suffix + f".{os.getpid()}.{threading.get_ident()}.tmp"
                )
                temporary.write_text(json.dumps({"last_sent_at": time.time()}), encoding="utf-8")
                os.chmod(temporary, 0o600)
                temporary.replace(rate_path)

    @staticmethod
    def _parse_expiry(value: Any) -> datetime:
        if value:
            try:
                kst = timezone(timedelta(hours=9))
                return datetime.strptime(str(value), "%Y%m%d%H%M%S").replace(tzinfo=kst).astimezone(timezone.utc)
            except ValueError:
                pass
        return datetime.now(timezone.utc) + timedelta(hours=23)

    @staticmethod
    def _response_json(response: requests.Response) -> dict[str, Any]:
        try:
            data = response.json()
        except ValueError as exc:
            raise KiwoomError(f"Kiwoom HTTP {response.status_code}: invalid JSON response") from exc
        if not response.ok or data.get("return_code") not in (None, 0):
            raise KiwoomError(data.get("return_msg") or f"Kiwoom HTTP {response.status_code}")
        return data

    def request(self, api_id: str, path: str, body: dict[str, Any], *, cont_yn: str = "N", next_key: str = "") -> dict[str, Any]:
        token = self.token()

        def send(access_token: str) -> requests.Response:
            self._throttle_flow_limited_request(api_id)
            return self.session.post(
                f"{self.config.base_url}{path}",
                json=body,
                headers={
                    "Content-Type": "application/json;charset=UTF-8",
                    "authorization": f"Bearer {access_token}",
                    "api-id": api_id,
                    "cont-yn": cont_yn,
                    "next-key": next_key,
                },
                timeout=15,
            )

        try:
            return self._response_json(send(token))
        except KiwoomError as exc:
            if "8005:" not in str(exc):
                raise
            refreshed = self._refresh_token(invalid_token=token)
            return self._response_json(send(refreshed))

    def domestic_quote(self, symbol: str) -> dict[str, Any]:
        if not symbol.isalnum() or len(symbol) != 6:
            raise ValueError("Domestic symbol must be a six-character code")
        return self.request("ka10001", "/api/dostk/stkinfo", {"stk_cd": symbol})

    def domestic_accounts(self) -> dict[str, Any]:
        """Return accounts currently linked to this App Key (ka00001)."""
        return self.request("ka00001", "/api/dostk/acnt", {})

    def domestic_balance(self, exchange: str = "KRX") -> dict[str, Any]:
        return self.request("kt00018", "/api/dostk/acnt", {"qry_tp": "1", "dmst_stex_tp": exchange})

    def domestic_executions(self, symbol: str = "") -> dict[str, Any]:
        """Return today's domestic fills from the linked account (ka10076)."""
        normalized_symbol = symbol.strip().upper()
        if normalized_symbol and (not normalized_symbol.isalnum() or len(normalized_symbol) != 6):
            raise ValueError("Domestic symbol must be empty or a six-character code")
        return self.request(
            "ka10076",
            "/api/dostk/acnt",
            {
                "stk_cd": normalized_symbol,
                "qry_tp": "1" if normalized_symbol else "0",
                "sell_tp": "0",
                "ord_no": "",
                "stex_tp": "0",
            },
        )

    def domestic_deposit(self, query_type: str = "3") -> dict[str, Any]:
        if query_type not in {"2", "3"}:
            raise ValueError("query_type must be 2 (normal) or 3 (estimated)")
        return self.request("kt00001", "/api/dostk/acnt", {"qry_tp": query_type})

    def domestic_margin_capacity(self, symbol: str, price: str = "") -> dict[str, Any]:
        """Return cash/margin buying power for one domestic symbol (kt00011)."""
        if not symbol.isalnum() or len(symbol) != 6:
            raise ValueError("Domestic symbol must be a six-character code")
        return self.request("kt00011", "/api/dostk/acnt", {"stk_cd": symbol, "uv": str(price)})

    def domestic_credit_capacity(self, symbol: str, price: str = "") -> dict[str, Any]:
        """Return credit-margin buying power for one domestic symbol (kt00012)."""
        if not symbol.isalnum() or len(symbol) != 6:
            raise ValueError("Domestic symbol must be a six-character code")
        return self.request("kt00012", "/api/dostk/acnt", {"stk_cd": symbol, "uv": str(price)})

    def domestic_credit_available(self, symbol: str) -> dict[str, Any]:
        """Ask whether a domestic symbol is eligible for a credit loan (kt20017)."""
        if not symbol.isalnum() or len(symbol) != 6:
            raise ValueError("Domestic symbol must be a six-character code")
        return self.request("kt20017", "/api/dostk/stkinfo", {"stk_cd": symbol})

    def domestic_top_gainers(self, market: str = "000") -> dict[str, Any]:
        """Return Kiwoom's previous-close percentage gain ranking."""
        return self.request(
            "ka10027",
            "/api/dostk/rkinfo",
            {
                "mrkt_tp": market,
                "sort_tp": "1",
                "trde_qty_cnd": "0000",
                "stk_cnd": "4",
                "crd_cnd": "0",
                "updown_incls": "0",
                "pric_cnd": "0",
                "trde_prica_cnd": "0",
                "stex_tp": "3",
            },
        )

    def us_quote(self, symbol: str, exchange: str = "ND") -> dict[str, Any]:
        """Fetch a US stock quote (usa20100) without placing an order."""
        exchange, symbol = self._us_instrument(exchange, symbol)
        return self.request("usa20100", "/api/us/mrkcond", {"stex_tp": exchange, "stk_cd": symbol})

    @staticmethod
    def _us_instrument(exchange: str, symbol: str) -> tuple[str, str]:
        normalized_exchange = exchange.strip().upper()
        if normalized_exchange not in {"ND", "NY", "NA"}:
            raise ValueError("US exchange must be ND (NASDAQ), NY (NYSE), or NA (AMEX)")
        normalized_symbol = symbol.strip().upper().replace(".", "/")
        if not normalized_symbol or len(normalized_symbol) > 12:
            raise ValueError("A US symbol up to 12 characters is required")
        return normalized_exchange, normalized_symbol

    def us_balance(self, exchange: str = "", symbol: str = "") -> dict[str, Any]:
        """Return the Kiwoom US ledger balance (ust21070)."""
        normalized_exchange = exchange.strip().upper()
        normalized_symbol = symbol.strip().upper().replace(".", "/")
        if normalized_exchange and normalized_exchange not in {"ND", "NY", "NA"}:
            raise ValueError("US exchange must be ND, NY, NA, or empty")
        if len(normalized_symbol) > 12:
            raise ValueError("A US symbol up to 12 characters is required")
        return self.request(
            "ust21070",
            "/api/us/acnt",
            {"stex_tp": normalized_exchange, "stk_cd": normalized_symbol},
        )

    def us_deposit(self) -> dict[str, Any]:
        """Return overseas cash balances (ust21110)."""
        return self.request("ust21110", "/api/us/acnt", {})

    def us_open_orders(self) -> dict[str, Any]:
        """Return current US open orders (ust21050)."""
        return self.request("ust21050", "/api/us/acnt", {})

    def us_executions(self) -> dict[str, Any]:
        """Return today's US order/execution confirmation rows (ust21510)."""
        return self.request("ust21510", "/api/us/acnt", {})

    def us_orderable(self, symbol: str, price: str, exchange: str = "ND") -> dict[str, Any]:
        """Return US orderable quantity when supported by the broker (ust31490).

        Kiwoom's mock server can reject this read-only TR with RC9000 even
        though mock orders themselves are available. Callers must therefore
        treat this method as an optional preflight and retain local limits.
        """
        normalized_exchange, normalized_symbol = self._us_instrument(exchange, symbol)
        return self.request(
            "ust31490",
            "/api/us/ordr",
            {"stex_tp": normalized_exchange, "stk_cd": normalized_symbol, "uv": str(price)},
        )

    def us_order(
        self,
        side: str,
        symbol: str,
        quantity: int,
        *,
        price: str = "",
        exchange: str = "ND",
        market: bool = True,
    ) -> dict[str, Any]:
        """Place a Kiwoom US stock order (ust20000/ust20001)."""
        if not self.config.live_trading_enabled:
            raise KiwoomError("Orders are locked; set KIWOOM_LIVE_TRADING_ENABLED=true explicitly")
        if quantity <= 0 or int(quantity) != quantity:
            raise ValueError("US stock quantity must be a positive integer")
        normalized_exchange, normalized_symbol = self._us_instrument(exchange, symbol)
        normalized_side = side.strip().lower()
        if normalized_side not in {"buy", "sell"}:
            raise ValueError("side must be buy or sell")
        if not market and not str(price).strip():
            raise ValueError("price is required for a US limit order")
        return self.request(
            "ust20000" if normalized_side == "buy" else "ust20001",
            "/api/us/ordr",
            {
                "stex_tp": normalized_exchange,
                "stk_cd": normalized_symbol,
                "ord_qty": str(quantity),
                "ord_uv": "" if market else str(price),
                "trde_tp": "03" if market else "00",
            },
        )

    def us_cancel_order(self, order_no: str, symbol: str, exchange: str = "ND") -> dict[str, Any]:
        """Cancel an unfilled US order (ust20003)."""
        if not self.config.live_trading_enabled:
            raise KiwoomError("Orders are locked; set KIWOOM_LIVE_TRADING_ENABLED=true explicitly")
        normalized_exchange, normalized_symbol = self._us_instrument(exchange, symbol)
        original = str(order_no or "").strip()
        if not original:
            raise ValueError("order_no is required")
        return self.request(
            "ust20003",
            "/api/us/ordr",
            {"orig_ord_no": original, "stex_tp": normalized_exchange, "stk_cd": normalized_symbol},
        )

    def domestic_order(self, side: str, symbol: str, quantity: int, *, price: str = "", exchange: str = "KRX", market: bool = True) -> dict[str, Any]:
        if not self.config.live_trading_enabled:
            raise KiwoomError("Orders are locked; set KIWOOM_LIVE_TRADING_ENABLED=true explicitly")
        if quantity <= 0 or not symbol.isalnum() or len(symbol) != 6:
            raise ValueError("A positive integer quantity and six-character symbol are required")
        side = side.lower()
        if side not in {"buy", "sell"}:
            raise ValueError("side must be buy or sell")
        return self.request(
            "kt10000" if side == "buy" else "kt10001",
            "/api/dostk/ordr",
            {"dmst_stex_tp": exchange, "stk_cd": symbol, "ord_qty": str(quantity), "ord_uv": "" if market else str(price), "trde_tp": "3" if market else "0", "cond_uv": ""},
        )

    def domestic_credit_order(
        self,
        side: str,
        symbol: str,
        quantity: int,
        *,
        price: str = "",
        exchange: str = "KRX",
        market: bool = True,
        credit_deal_type: str = "99",
        loan_date: str = "",
    ) -> dict[str, Any]:
        """Place a domestic credit order (kt10006/kt10007).

        Credit sells default to ``99`` (aggregate credit-loan repayment), which
        does not require a particular loan date. The caller is still expected
        to verify broker capability before using this method.
        """
        if not self.config.live_trading_enabled:
            raise KiwoomError("Orders are locked; set KIWOOM_LIVE_TRADING_ENABLED=true explicitly")
        if quantity <= 0 or not symbol.isalnum() or len(symbol) != 6:
            raise ValueError("A positive integer quantity and six-character symbol are required")
        side = side.lower()
        if side not in {"buy", "sell"}:
            raise ValueError("side must be buy or sell")
        if credit_deal_type not in {"33", "99"}:
            raise ValueError("credit_deal_type must be 33 (loan) or 99 (aggregate loan)")
        body = {
            "dmst_stex_tp": exchange,
            "stk_cd": symbol,
            "ord_qty": str(quantity),
            "ord_uv": "" if market else str(price),
            "trde_tp": "3" if market else "0",
            "cond_uv": "",
        }
        if side == "sell":
            body.update({"crd_deal_tp": credit_deal_type, "crd_loan_dt": loan_date})
        return self.request(
            "kt10006" if side == "buy" else "kt10007",
            "/api/dostk/crdordr",
            body,
        )
