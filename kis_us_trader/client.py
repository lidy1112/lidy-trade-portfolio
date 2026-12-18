from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import requests

from .config import KISConfig


KST = timezone(timedelta(hours=9))


class KISError(RuntimeError):
    pass


@dataclass(frozen=True)
class Quote:
    symbol: str
    exchange: str
    price: Decimal | None
    raw: dict[str, Any]


class KISClient:
    def __init__(self, config: KISConfig, timeout: float = 10.0) -> None:
        self.config = config
        self.timeout = timeout
        self.session = requests.Session()

    def issue_access_token(self, force: bool = False) -> str:
        if self.config.env == "mock":
            return "mock-access-token"
        self.config.validate_for_api()
        cached = self._load_cached_token()
        if cached and not force:
            return cached

        url = f"{self.config.base_url}/oauth2/tokenP"
        payload = {
            "grant_type": "client_credentials",
            "appkey": self.config.app_key,
            "appsecret": self.config.app_secret,
        }
        response = self.session.post(url, json=payload, timeout=self.timeout)
        data = self._parse_response(response)
        token = data.get("access_token")
        if not token:
            raise KISError(f"Token response did not include access_token: {data}")

        expires_in = int(data.get("expires_in", 0) or 0)
        expires_at = time.time() + max(expires_in - 300, 60)
        self._write_cached_token(token, expires_at)
        return token

    def token_status(self) -> dict[str, Any]:
        if self.config.env == "mock":
            return {
                "cached": True,
                "valid": True,
                "path": "mock memory",
                "cached_at": datetime.now(KST).isoformat(),
                "expires_at": "never",
            }
        path = self.config.token_cache_path
        if not path.exists():
            return {"cached": False, "valid": False, "path": str(path)}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            return {"cached": True, "valid": False, "path": str(path), "error": "invalid json"}

        expires_at = float(data.get("expires_at", 0) or 0)
        return {
            "cached": True,
            "valid": expires_at > time.time(),
            "path": str(path),
            "cached_at": data.get("cached_at"),
            "expires_at": datetime.fromtimestamp(expires_at, KST).isoformat() if expires_at else None,
        }

    def quote(self, symbol: str, exchange: str = "NAS") -> Quote:
        if self.config.env == "mock":
            return mock_quote(symbol, exchange)
        data = self.get(
            "/uapi/overseas-price/v1/quotations/price",
            tr_id="HHDFS00000300",
            params={"AUTH": "", "EXCD": exchange, "SYMB": symbol.upper()},
        )
        output = data.get("output", {}) or {}
        price = first_decimal(output, ["last", "ovrs_nmix_prpr", "stck_prpr", "clos"])
        return Quote(symbol=symbol.upper(), exchange=exchange, price=price, raw=output)

    def price_detail(self, symbol: str, exchange: str = "NAS") -> dict[str, Any]:
        if self.config.env == "mock":
            quote = mock_quote(symbol, exchange)
            return {
                **quote.raw,
                "mock": True,
                "symbol": quote.symbol,
                "exchange": quote.exchange,
                "description": "Mock price detail for UI and workflow tests.",
            }
        data = self.get(
            "/uapi/overseas-price/v1/quotations/price-detail",
            tr_id="HHDFS76200200",
            params={"AUTH": "", "EXCD": exchange, "SYMB": symbol.upper()},
        )
        return data.get("output", {}) or {}

    def minute_chart(
        self,
        symbol: str,
        exchange: str = "NAS",
        interval: int = 1,
        range_days: int = 7,
        max_pages: int = 20,
    ) -> dict[str, Any]:
        if self.config.env == "mock":
            return yahoo_minute_chart(symbol, interval=interval)
        return self.kis_minute_chart(symbol, exchange, interval, range_days, max_pages)

    def kis_minute_chart(
        self,
        symbol: str,
        exchange: str,
        interval: int,
        range_days: int,
        max_pages: int,
    ) -> dict[str, Any]:
        points: list[dict[str, Any]] = []
        next_flag = ""
        keyb = ""
        cutoff = datetime.now(KST) - timedelta(days=range_days)

        for page in range(max_pages):
            data = self.get(
                "/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice",
                tr_id="HHDFS76950200",
                params={
                    "AUTH": "",
                    "EXCD": exchange,
                    "SYMB": symbol.upper(),
                    "NMIN": str(interval),
                    "PINC": "1",
                    "NEXT": next_flag,
                    "NREC": "120",
                    "FILL": "",
                    "KEYB": keyb,
                },
            )
            rows = data.get("output2") or []
            if isinstance(rows, dict):
                rows = [rows]
            new_points = [point for row in rows if (point := normalize_kis_minute_row(row))]
            if not new_points:
                break
            points.extend(new_points)

            oldest = min(parse_point_time(point["time"]) for point in new_points)
            if oldest <= cutoff:
                break

            last_time = min(parse_point_time(point["time"]) for point in new_points)
            keyb = (last_time - timedelta(minutes=interval)).strftime("%Y%m%d%H%M%S")
            next_flag = "1"
            time.sleep(0.05)

        unique = {point["time"]: point for point in points}
        normalized = sorted(unique.values(), key=lambda point: point["time"])
        normalized = [point for point in normalized if parse_point_time(point["time"]) >= cutoff]
        return {
            "symbol": symbol.upper(),
            "exchange": exchange,
            "interval": interval,
            "range_days": range_days,
            "provider": "KIS",
            "points": normalized,
        }

    def balance(self, exchange: str = "NASD", currency: str = "USD") -> dict[str, Any]:
        if self.config.env == "mock":
            return {
                "rt_cd": "0",
                "msg_cd": "MOCK0000",
                "msg1": "mock balance",
                "output1": {
                    "ovrs_tot_pfls": "128.45",
                    "tot_evlu_pfls_amt": "128.45",
                    "frcr_buy_amt_smtl": "720.00",
                    "ovrs_rlzt_pfls_amt": "0.00",
                    "mock": True,
                },
                "output2": [
                    {
                        "ovrs_pdno": "AAPL",
                        "ovrs_item_name": "Apple Inc.",
                        "ovrs_excg_cd": exchange,
                        "tr_crcy_cd": currency,
                        "ovrs_cblc_qty": "2",
                        "pchs_avg_pric": "190.00",
                        "now_pric2": str(mock_quote("AAPL", "NAS").price),
                    },
                    {
                        "ovrs_pdno": "MSFT",
                        "ovrs_item_name": "Microsoft Corp.",
                        "ovrs_excg_cd": exchange,
                        "tr_crcy_cd": currency,
                        "ovrs_cblc_qty": "1",
                        "pchs_avg_pric": "430.00",
                        "now_pric2": str(mock_quote("MSFT", "NAS").price),
                    },
                ],
            }
        tr_id = "TTTS3012R" if self.config.env == "live" else "VTTS3012R"
        return self.get(
            "/uapi/overseas-stock/v1/trading/inquire-balance",
            tr_id=tr_id,
            params={
                "CANO": self.config.account_no,
                "ACNT_PRDT_CD": self.config.account_product_code,
                "OVRS_EXCG_CD": exchange,
                "TR_CRCY_CD": currency,
                "CTX_AREA_FK200": "",
                "CTX_AREA_NK200": "",
            },
        )

    def domestic_quote(self, symbol: str, market_division: str = "J") -> Quote:
        code = domestic_symbol_code(symbol)
        if self.config.env == "mock":
            price = mock_domestic_price(code)
            return Quote(
                symbol=code,
                exchange=market_division,
                price=price,
                raw={"mock": True, "stck_shrn_iscd": code, "stck_prpr": str(price)},
            )
        data = self.get(
            "/uapi/domestic-stock/v1/quotations/inquire-price",
            tr_id="FHKST01010100",
            params={"FID_COND_MRKT_DIV_CODE": market_division, "FID_INPUT_ISCD": code},
        )
        output = data.get("output", {}) or {}
        return Quote(code, market_division, first_decimal(output, ["stck_prpr"]), output)

    def domestic_minute_chart(
        self,
        symbol: str,
        hour: str | None = None,
        market_division: str = "J",
        include_past: bool = True,
    ) -> dict[str, Any]:
        code = domestic_symbol_code(symbol)
        if self.config.env == "mock":
            return mock_domestic_minute_chart(code)
        data = self.get(
            "/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",
            tr_id="FHKST03010200",
            params={
                "FID_COND_MRKT_DIV_CODE": market_division,
                "FID_INPUT_ISCD": code,
                "FID_INPUT_HOUR_1": hour or datetime.now(KST).strftime("%H%M%S"),
                "FID_PW_DATA_INCU_YN": "Y" if include_past else "N",
                "FID_ETC_CLS_CODE": "",
            },
        )
        rows = data.get("output2") or []
        if isinstance(rows, dict):
            rows = [rows]
        return {
            "symbol": code,
            "exchange": market_division,
            "provider": "KIS domestic",
            "points": [point for row in rows if (point := normalize_domestic_minute_row(row))],
            "raw_summary": data.get("output1") or {},
        }

    def domestic_balance(self, after_hours: str = "N") -> dict[str, Any]:
        if self.config.env == "mock":
            return {
                "rt_cd": "0",
                "msg_cd": "MOCK0000",
                "msg1": "mock domestic balance",
                "output1": [],
                "output2": [{"dnca_tot_amt": "10000000", "tot_evlu_amt": "10000000", "mock": True}],
            }
        tr_id = "TTTC8434R" if self.config.env == "live" else "VTTC8434R"
        return self.get(
            "/uapi/domestic-stock/v1/trading/inquire-balance",
            tr_id=tr_id,
            params={
                "CANO": self.config.account_no,
                "ACNT_PRDT_CD": self.config.account_product_code,
                "AFHR_FLPR_YN": after_hours,
                "OFL_YN": "",
                "INQR_DVSN": "02",
                "UNPR_DVSN": "01",
                "FUND_STTL_ICLD_YN": "N",
                "FNCG_AMT_AUTO_RDPT_YN": "N",
                "PRCS_DVSN": "00",
                "CTX_AREA_FK100": "",
                "CTX_AREA_NK100": "",
            },
        )

    def websocket_approval_key(self) -> str:
        if self.config.env == "mock":
            return "mock-approval-key"
        self.config.validate_for_api()
        response = self.session.post(
            f"{self.config.base_url}/oauth2/Approval",
            headers={"content-type": "application/json; charset=utf-8"},
            json={"grant_type": "client_credentials", "appkey": self.config.app_key, "secretkey": self.config.app_secret},
            timeout=self.timeout,
        )
        data = self._parse_response(response)
        key = data.get("approval_key")
        if not key:
            raise KISError(f"WebSocket approval response did not include approval_key: {data}")
        return str(key)

    def domestic_buyable(self, symbol: str, price: str, order_type: str = "01") -> dict[str, Any]:
        code = domestic_symbol_code(symbol)
        Decimal(price)
        if self.config.env == "mock":
            return {"rt_cd": "0", "msg_cd": "MOCK0000", "output": {"nrcvb_buy_qty": "10", "nrcvb_buy_amt": "1000000", "mock": True}}
        tr_id = "TTTC8908R" if self.config.env == "live" else "VTTC8908R"
        return self.get(
            "/uapi/domestic-stock/v1/trading/inquire-psbl-order",
            tr_id=tr_id,
            params={
                "CANO": self.config.account_no, "ACNT_PRDT_CD": self.config.account_product_code,
                "PDNO": code, "ORD_UNPR": str(price), "ORD_DVSN": order_type,
                "CMA_EVLU_AMT_ICLD_YN": "N", "OVRS_ICLD_YN": "N",
            },
        )

    def domestic_executions(
        self, start_date: str | None = None, end_date: str | None = None, symbol: str = "", execution: str = "00"
    ) -> dict[str, Any]:
        today = datetime.now(KST).strftime("%Y%m%d")
        start, end = start_date or today, end_date or today
        if self.config.env == "mock":
            return {"rt_cd": "0", "msg_cd": "MOCK0000", "output1": [], "output2": {"mock": True}}
        tr_id = "TTTC0081R" if self.config.env == "live" else "VTTC0081R"
        return self.get(
            "/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
            tr_id=tr_id,
            params={
                "CANO": self.config.account_no, "ACNT_PRDT_CD": self.config.account_product_code,
                "INQR_STRT_DT": start, "INQR_END_DT": end, "SLL_BUY_DVSN_CD": "00",
                "PDNO": domestic_symbol_code(symbol) if symbol else "", "CCLD_DVSN": execution,
                "INQR_DVSN": "00", "INQR_DVSN_3": "00", "ORD_GNO_BRNO": "", "ODNO": "",
                "INQR_DVSN_1": "", "CTX_AREA_FK100": "", "CTX_AREA_NK100": "", "EXCG_ID_DVSN_CD": "ALL",
            },
        )

    def domestic_cancel_order(
        self,
        original_order_no: str,
        organization_no: str,
        quantity: int,
        price: str = "0",
        order_type: str = "00",
        exchange: str = "KRX",
        revise: bool = False,
        all_remaining: bool = True,
        execute: bool = False,
    ) -> dict[str, Any]:
        if not original_order_no or not organization_no or quantity <= 0:
            raise ValueError("original_order_no, organization_no and positive quantity are required")
        body = {
            "CANO": self.config.account_no, "ACNT_PRDT_CD": self.config.account_product_code,
            "KRX_FWDG_ORD_ORGNO": organization_no, "ORGN_ODNO": original_order_no,
            "ORD_DVSN": order_type, "RVSE_CNCL_DVSN_CD": "01" if revise else "02",
            "ORD_QTY": str(quantity), "ORD_UNPR": str(price), "QTY_ALL_ORD_YN": "Y" if all_remaining else "N",
            "EXCG_ID_DVSN_CD": exchange, "CNDT_PRIC": "",
        }
        tr_id = "TTTC0013U" if self.config.env == "live" else "VTTC0013U"
        if self.config.env == "mock":
            return mock_order_result(tr_id, body, execute, market="KR")
        if not execute:
            return {"dry_run": True, "message": "Cancel/revise was validated but not sent.", "tr_id": tr_id, "request": body}
        return self.post("/uapi/domestic-stock/v1/trading/order-rvsecncl", tr_id=tr_id, body=body, include_hashkey=True)

    def domestic_order(
        self,
        side: str,
        symbol: str,
        quantity: int,
        limit_price: str,
        order_type: str = "00",
        exchange: str = "KRX",
        execute: bool = False,
    ) -> dict[str, Any]:
        side = side.lower()
        if side not in {"buy", "sell"}:
            raise ValueError("side must be 'buy' or 'sell'")
        if quantity <= 0:
            raise ValueError("quantity must be greater than 0")
        price = Decimal(limit_price)
        if price < 0:
            raise ValueError("limit_price must not be negative")
        code = domestic_symbol_code(symbol)
        tr_id = domestic_order_tr_id(side, self.config.env)
        body = {
            "CANO": self.config.account_no,
            "ACNT_PRDT_CD": self.config.account_product_code,
            "PDNO": code,
            "ORD_DVSN": order_type,
            "ORD_QTY": str(quantity),
            "ORD_UNPR": str(limit_price),
            "EXCG_ID_DVSN_CD": exchange,
            "SLL_TYPE": "01" if side == "sell" else "",
            "CNDT_PRIC": "",
        }
        if self.config.env == "mock":
            return mock_order_result(tr_id, body, execute, market="KR")
        if not execute:
            return {
                "dry_run": True,
                "message": "Domestic order was validated but not sent. Add --execute to place it.",
                "tr_id": tr_id,
                "request": body,
            }
        return self.post(
            "/uapi/domestic-stock/v1/trading/order-cash",
            tr_id=tr_id,
            body=body,
            include_hashkey=True,
        )

    def order(
        self,
        side: str,
        symbol: str,
        quantity: int,
        limit_price: str,
        exchange: str = "NASD",
        order_type: str = "00",
        execute: bool = False,
    ) -> dict[str, Any]:
        side = side.lower()
        if side not in {"buy", "sell"}:
            raise ValueError("side must be 'buy' or 'sell'")
        if quantity <= 0:
            raise ValueError("quantity must be greater than 0")
        Decimal(limit_price)

        tr_id = order_tr_id(side, exchange, self.config.env)
        payload = {
            "CANO": self.config.account_no,
            "ACNT_PRDT_CD": self.config.account_product_code,
            "OVRS_EXCG_CD": exchange,
            "PDNO": symbol.upper(),
            "ORD_QTY": str(quantity),
            "OVRS_ORD_UNPR": str(limit_price),
            "CTAC_TLNO": self.config.contact_phone,
            "MGCO_APTM_ODNO": "",
            "SLL_TYPE": "00" if side == "sell" else "",
            "ORD_SVR_DVSN_CD": "0",
            "ORD_DVSN": order_type,
        }

        if self.config.env == "mock":
            return {
                "dry_run": not execute,
                "mock": True,
                "message": "Mock order accepted locally. No real KIS API request was sent.",
                "tr_id": tr_id,
                "request": payload,
                "output": {
                    "KRX_FWDG_ORD_ORGNO": "MOCK",
                    "ODNO": f"M{int(time.time())}",
                    "ORD_TMD": datetime.now(KST).strftime("%H%M%S"),
                },
            }

        if not execute:
            return {
                "dry_run": True,
                "message": "Order was validated but not sent. Add --execute to place it.",
                "tr_id": tr_id,
                "request": payload,
            }

        return self.post(
            "/uapi/overseas-stock/v1/trading/order",
            tr_id=tr_id,
            body=payload,
            include_hashkey=True,
        )

    def overseas_buyable(self, symbol: str, price: str, exchange: str = "NASD") -> dict[str, Any]:
        Decimal(price)
        if self.config.env == "mock":
            return {"rt_cd": "0", "msg_cd": "MOCK0000", "output": {"frcr_ord_psbl_amt1": "1000.00", "max_ord_psbl_qty": "5", "mock": True}}
        tr_id = "TTTS3007R" if self.config.env == "live" else "VTTS3007R"
        return self.get("/uapi/overseas-stock/v1/trading/inquire-psamount", tr_id, {
            "CANO": self.config.account_no, "ACNT_PRDT_CD": self.config.account_product_code,
            "OVRS_EXCG_CD": exchange, "OVRS_ORD_UNPR": str(price), "ITEM_CD": symbol.upper(),
        })

    def overseas_executions(self, start_date: str | None = None, end_date: str | None = None, exchange: str = "", symbol: str = "") -> dict[str, Any]:
        today = datetime.now(KST).strftime("%Y%m%d")
        if self.config.env == "mock":
            return {"rt_cd": "0", "msg_cd": "MOCK0000", "output": []}
        tr_id = "TTTS3035R" if self.config.env == "live" else "VTTS3035R"
        demo = self.config.env != "live"
        return self.get("/uapi/overseas-stock/v1/trading/inquire-ccnl", tr_id, {
            "CANO": self.config.account_no, "ACNT_PRDT_CD": self.config.account_product_code,
            "PDNO": "" if demo else (symbol.upper() or "%"), "ORD_STRT_DT": start_date or today,
            "ORD_END_DT": end_date or today, "SLL_BUY_DVSN": "00", "CCLD_NCCS_DVSN": "00",
            "OVRS_EXCG_CD": "" if demo else (exchange or "%"), "SORT_SQN": "DS", "ORD_DT": "",
            "ORD_GNO_BRNO": "", "ODNO": "", "CTX_AREA_NK200": "", "CTX_AREA_FK200": "",
        })

    def overseas_cancel_order(self, symbol: str, original_order_no: str, quantity: int, price: str = "0", exchange: str = "NASD", revise: bool = False, execute: bool = False) -> dict[str, Any]:
        if not original_order_no or quantity <= 0:
            raise ValueError("original_order_no and positive quantity are required")
        body = {
            "CANO": self.config.account_no, "ACNT_PRDT_CD": self.config.account_product_code,
            "OVRS_EXCG_CD": exchange, "PDNO": symbol.upper(), "ORGN_ODNO": original_order_no,
            "RVSE_CNCL_DVSN_CD": "01" if revise else "02", "ORD_QTY": str(quantity),
            "OVRS_ORD_UNPR": str(price), "MGCO_APTM_ODNO": "", "ORD_SVR_DVSN_CD": "0",
        }
        tr_id = "TTTT1004U" if self.config.env == "live" else "VTTT1004U"
        if self.config.env == "mock":
            return mock_order_result(tr_id, body, execute, market="US")
        if not execute:
            return {"dry_run": True, "message": "Overseas cancel/revise was validated but not sent.", "tr_id": tr_id, "request": body}
        return self.post("/uapi/overseas-stock/v1/trading/order-rvsecncl", tr_id, body, include_hashkey=True)

    def get(self, path: str, tr_id: str, params: dict[str, Any]) -> dict[str, Any]:
        response = self.session.get(
            f"{self.config.base_url}{path}",
            headers=self._headers(tr_id),
            params=params,
            timeout=self.timeout,
        )
        return self._parse_response(response)

    def post(
        self,
        path: str,
        tr_id: str,
        body: dict[str, Any],
        include_hashkey: bool = False,
    ) -> dict[str, Any]:
        headers = self._headers(tr_id)
        if include_hashkey:
            headers["hashkey"] = self.hashkey(body)
        response = self.session.post(
            f"{self.config.base_url}{path}",
            headers=headers,
            json=body,
            timeout=self.timeout,
        )
        return self._parse_response(response)

    def hashkey(self, body: dict[str, Any]) -> str:
        response = self.session.post(
            f"{self.config.base_url}/uapi/hashkey",
            headers={
                "content-type": "application/json; charset=utf-8",
                "appkey": self.config.app_key,
                "appsecret": self.config.app_secret,
            },
            json=body,
            timeout=self.timeout,
        )
        data = self._parse_response(response)
        hash_value = data.get("HASH") or data.get("hash")
        if not hash_value:
            raise KISError(f"Hashkey response did not include HASH: {data}")
        return hash_value

    def _headers(self, tr_id: str) -> dict[str, str]:
        token = self.issue_access_token()
        return {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": self.config.app_key,
            "appsecret": self.config.app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }

    def _load_cached_token(self) -> str | None:
        path = self.config.token_cache_path
        if not path.exists():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            return None
        if float(data.get("expires_at", 0)) <= time.time():
            return None
        token = data.get("access_token")
        return str(token) if token else None

    def _write_cached_token(self, token: str, expires_at: float) -> None:
        path = self.config.token_cache_path
        path.write_text(
            json.dumps(
                {
                    "access_token": token,
                    "expires_at": expires_at,
                    "cached_at": datetime.now(KST).isoformat(),
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

    @staticmethod
    def _parse_response(response: requests.Response) -> dict[str, Any]:
        try:
            data = response.json()
        except ValueError as exc:
            raise KISError(f"Non-JSON response ({response.status_code}): {response.text}") from exc

        if response.status_code >= 400:
            raise KISError(f"HTTP {response.status_code}: {data}")

        rt_cd = data.get("rt_cd")
        if rt_cd not in (None, "0"):
            code = data.get("msg_cd", "UNKNOWN")
            message = data.get("msg1", data)
            raise KISError(f"KIS API error {code}: {message}")

        return data


def order_tr_id(side: str, exchange: str, env: str) -> str:
    if exchange not in {"NASD", "NYSE", "AMEX"}:
        raise ValueError("This starter supports US order exchanges only: NASD, NYSE, AMEX")
    real = "TTTT1002U" if side == "buy" else "TTTT1006U"
    if env == "live":
        return real
    return "V" + real[1:]


def domestic_order_tr_id(side: str, env: str) -> str:
    if side not in {"buy", "sell"}:
        raise ValueError("side must be 'buy' or 'sell'")
    if env == "live":
        return "TTTC0012U" if side == "buy" else "TTTC0011U"
    return "VTTC0012U" if side == "buy" else "VTTC0011U"


def domestic_symbol_code(symbol: str) -> str:
    code = symbol.upper().removesuffix(".KS").removesuffix(".KQ")
    if not (code.isdigit() and len(code) == 6):
        raise ValueError("Domestic stock symbol must be a 6-digit code or a .KS/.KQ symbol")
    return code


def mock_domestic_price(symbol: str) -> Decimal:
    prices = {"005930": Decimal("87000"), "000660": Decimal("290000"), "091160": Decimal("52000")}
    return prices.get(symbol, Decimal("10000") + Decimal(int(symbol[-3:])))


def mock_order_result(tr_id: str, request: dict[str, Any], execute: bool, market: str) -> dict[str, Any]:
    return {
        "dry_run": not execute,
        "mock": True,
        "market": market,
        "message": "Mock order accepted locally. No real KIS API request was sent.",
        "tr_id": tr_id,
        "request": request,
        "output": {"KRX_FWDG_ORD_ORGNO": "MOCK", "ODNO": f"M{int(time.time())}", "ORD_TMD": datetime.now(KST).strftime("%H%M%S")},
    }


def normalize_domestic_minute_row(row: dict[str, Any]) -> dict[str, Any] | None:
    date = str(row.get("stck_bsop_date") or "")
    hour = str(row.get("stck_cntg_hour") or "").zfill(6)
    price = first_decimal(row, ["stck_prpr"])
    if len(date) != 8 or len(hour) != 6 or price is None:
        return None
    ts = datetime.strptime(date + hour, "%Y%m%d%H%M%S").replace(tzinfo=KST)
    return {
        "time": ts.isoformat(),
        "price": float(price),
        "open": decimal_float(row.get("stck_oprc")),
        "high": decimal_float(row.get("stck_hgpr")),
        "low": decimal_float(row.get("stck_lwpr")),
        "close": float(price),
        "volume": decimal_float(row.get("cntg_vol")),
    }


def mock_domestic_minute_chart(symbol: str) -> dict[str, Any]:
    price = mock_domestic_price(symbol)
    now = datetime.now(KST).replace(second=0, microsecond=0)
    points = []
    for offset in range(30, -1, -1):
        ts = now - timedelta(minutes=offset)
        close = price + Decimal(30 - offset) * Decimal("10")
        points.append({"time": ts.isoformat(), "price": float(close), "open": float(close), "high": float(close), "low": float(close), "close": float(close), "volume": 1000 + offset})
    return {"symbol": symbol, "exchange": "J", "provider": "KIS domestic mock", "points": points, "raw_summary": {"mock": True}}


def decimal_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(Decimal(str(value)))
    except Exception:
        return None


def mock_quote(symbol: str, exchange: str = "NAS") -> Quote:
    symbol = symbol.upper()
    base_prices = {
        "AAPL": Decimal("210.25"),
        "GOOGL": Decimal("294.35"),
        "MSFT": Decimal("495.40"),
        "TSLA": Decimal("305.80"),
        "NVDA": Decimal("158.65"),
        "AMZN": Decimal("224.10"),
        "META": Decimal("785.25"),
        "AVGO": Decimal("352.70"),
        "TSM": Decimal("302.15"),
        "BRK.B": Decimal("548.90"),
        "BRK-B": Decimal("548.90"),
    }
    base = base_prices.get(symbol, Decimal("100.00") + Decimal(len(symbol) * 7))
    tick = Decimal(int(time.time()) % 17) / Decimal("100")
    price = base + tick
    return Quote(
        symbol=symbol,
        exchange=exchange,
        price=price,
        raw={
            "mock": True,
            "last": str(price),
            "ovrs_nmix_prpr": str(price),
            "symb": symbol,
            "excd": exchange,
            "xymd": datetime.now(KST).strftime("%Y%m%d"),
            "xhms": datetime.now(KST).strftime("%H%M%S"),
        },
    )


def yahoo_minute_chart(symbol: str, interval: int = 1) -> dict[str, Any]:
    normalized = symbol.upper()
    yahoo_symbol = normalized if normalized.endswith((".KS", ".KQ")) else normalized.replace(".", "-")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_symbol}"
    response = requests.get(
        url,
        params={"range": "5d", "interval": f"{interval}m", "includePrePost": "false"},
        timeout=10,
        headers={"user-agent": "lidy-us-trader/0.1"},
    )
    data = KISClient._parse_response(response)
    chart = data.get("chart", {})
    error = chart.get("error")
    if error:
        raise KISError(f"Yahoo chart error: {error}")
    results = chart.get("result") or []
    if not results:
        raise KISError("Yahoo chart response did not include result data")

    result = results[0]
    timestamps = result.get("timestamp") or []
    quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
    closes = quote.get("close") or []
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    volumes = quote.get("volume") or []
    points = []
    for index, ts in enumerate(timestamps):
        close = closes[index] if index < len(closes) else None
        if close is None:
            continue
        dt = datetime.fromtimestamp(int(ts), timezone.utc).astimezone(KST)
        points.append(
            {
                "time": dt.isoformat(),
                "price": float(close),
                "open": value_at(opens, index),
                "high": value_at(highs, index),
                "low": value_at(lows, index),
                "volume": value_at(volumes, index),
            }
        )
    return {
        "symbol": symbol.upper(),
        "exchange": "YAHOO",
        "interval": interval,
        "range_days": 7,
        "provider": "Yahoo Finance",
        "points": points,
    }


def normalize_kis_minute_row(row: dict[str, Any]) -> dict[str, Any] | None:
    ymd = first_string(row, ["xymd", "stck_bsop_date", "date", "ymd"])
    hms = first_string(row, ["xhms", "stck_cntg_hour", "time", "hms"])
    price = first_float(row, ["last", "ovrs_nmix_prpr", "stck_prpr", "clos", "close"])
    if not ymd or not hms or price is None:
        return None
    hms = hms.ljust(6, "0")[:6]
    dt = datetime.strptime(ymd + hms, "%Y%m%d%H%M%S").replace(tzinfo=KST)
    return {
        "time": dt.isoformat(),
        "price": price,
        "open": first_float(row, ["open", "ovrs_nmix_oprc", "stck_oprc"]),
        "high": first_float(row, ["high", "ovrs_nmix_hgpr", "stck_hgpr"]),
        "low": first_float(row, ["low", "ovrs_nmix_lwpr", "stck_lwpr"]),
        "volume": first_float(row, ["evol", "acml_vol", "tvol", "volume"]),
    }


def first_string(values: dict[str, Any], keys: list[str]) -> str | None:
    for key in keys:
        value = values.get(key)
        if value not in (None, ""):
            return str(value)
    return None


def first_float(values: dict[str, Any], keys: list[str]) -> float | None:
    for key in keys:
        value = values.get(key)
        if value not in (None, ""):
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
    return None


def value_at(values: list[Any], index: int) -> float | int | None:
    if index >= len(values) or values[index] is None:
        return None
    return values[index]


def parse_point_time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def first_decimal(values: dict[str, Any], keys: list[str]) -> Decimal | None:
    for key in keys:
        value = values.get(key)
        if value not in (None, ""):
            try:
                return Decimal(str(value))
            except Exception:
                continue
    return None


def pretty_json(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, indent=2, default=str)
