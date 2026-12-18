from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import mimetypes
import os
import re
import secrets
import statistics
import subprocess
import threading
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

import pg8000.dbapi

from .client import KISClient, KISError
from .collector import (
    FORCED_US_TARGET_SYMBOLS,
    KOREA_FIXED_TARGETS,
    US_SINGLE_STOCK_ETF_DETAILS,
    US_SINGLE_STOCK_ETF_SYMBOLS,
    US_WATCH_ONLY_SYMBOLS,
    PostgresSink,
    YahooQuoteProvider,
    bar_row,
    custom_symbol_expiry,
    fetch_korea_top_gainers,
    fetch_korea_symbol_name,
    fetch_sp500_constituents,
    fetch_symbol_name,
    now_kst_iso,
    normalize_user_symbol,
    read_sp500_cache,
    read_custom_symbol_details,
    unique_symbols,
    write_custom_symbol_details,
)
from .config import KISConfig
from .market_intelligence import parse_datetime as parse_market_datetime
from .market_intelligence import read_snapshot as read_market_intelligence
from .market_strategy import profile_for
from .paper import (
    ACCOUNT_ID,
    ALL_STRATEGIES,
    STRATEGIES,
    PaperStore,
    Candidate,
    pause_paper_engines,
    paper_snapshot_allowed,
    paper_status_payload,
    paper_trading_allowed,
    resume_paper_engines,
    score_points as paper_score_points,
    selected_kr_strategies,
)
from .live_orders import DomesticOrderGateway, OrderLimits
from .live_accounting import LiveStrategyLedger
from kiwoom_trader.client import KiwoomClient as KiwoomRestClient
from kiwoom_trader.config import KiwoomConfig as KiwoomRestConfig
from kiwoom_trader.mock_executor import verify_expected_account
from kiwoom_trader.live_us import (
    KiwoomUSLiveGateway,
    ensure_live_us_schema,
)
from kiwoom_trader.us_mock_executor import (
    broker_ledger_realized_pnl,
    us_account_snapshot as read_kiwoom_us_account,
)

KST = timezone(timedelta(hours=9))
ET = ZoneInfo("America/New_York")
SESSION_COOKIE = "lidy_session"
SESSION_DAYS = 1
REMEMBER_SESSION_DAYS = 30
STATIC_DIR = Path(__file__).with_name("static")
PAPER_RUNTIME_DELAY_SECONDS = 45
PAPER_RUNTIME_TIMEOUT_SECONDS = 180
COLLECTOR_RUNTIME_TIMEOUT_SECONDS = 180
US_COLLECTOR_RUNTIME_TIMEOUT_SECONDS = 900
KIS_US_WS_STATUS_MAX_AGE_SECONDS = 90
KIWOOM_BRIDGE_STATUS_MAX_AGE_SECONDS = 45
SYSTEM_SERVICES = (
    ("web", "웹 서버", "com.lidy.trader.web"),
    ("us_collector", "미국 시세 수집", "com.lidy.trader.us-collector"),
    ("us_paper", "미국 전략 엔진", "com.lidy.trader.us-paper"),
    ("us_kiwoom_mock", "키움 미국 모의주문", "com.lidy.trader.us-kiwoom-mock"),
    ("kr_collector", "국내 시세 수집", "com.lidy.trader.kr-collector"),
    ("kr_paper", "국내 전략 엔진", "com.lidy.trader.kr-paper"),
    ("kr_kiwoom_mock", "키움 모의계좌 주문", "com.lidy.trader.kr-kiwoom-mock"),
)
KIWOOM_ACCOUNT_CACHE_SECONDS = 5.0
_KIWOOM_ACCOUNT_CACHE: tuple[float, dict[str, Any]] | None = None
_KIWOOM_ACCOUNT_LOCK = threading.Lock()
_KIWOOM_US_ACCOUNT_CACHE: tuple[float, dict[str, Any]] | None = None
_KIWOOM_US_ACCOUNT_LOCK = threading.Lock()
_KIWOOM_KR_LIVE_ACCOUNT_CACHE: tuple[float, dict[str, Any]] | None = None
_KIWOOM_KR_LIVE_ACCOUNT_LOCK = threading.Lock()
KOREA_SYMBOL_NAME_CACHE = {row["symbol"]: row.get("name") or "" for row in KOREA_FIXED_TARGETS}

PAGE_PERMISSIONS = {
    "page.portal": "Main 포탈",
    "page.paper": "키움 모의투자",
    "page.account": "계좌정보",
    "page.kis_domestic": "KIS 국내 API",
    "page.kis_overseas": "KIS 미국 API",
    "page.live_us": "키움 미국 실거래",
    "page.live_kr": "키움 국내 실거래",
    "page.strategy": "실시간 전략 상태",
    "page.output": "응답",
}
ACTION_PERMISSIONS = {
    "action.issue_token": "토큰 발급",
    "action.custom_symbols": "수동 종목 관리",
    "action.close_position": "보유종목 즉시 청산",
    "action.strategy_control": "전략 ON/OFF",
    "action.order": "주문 API 호출",
    "action.live_us_order": "키움 미국 실거래 주문",
}
DEFAULT_USER_PERMISSIONS = {
    # A newly registered user must never see or invoke the live account page
    # until an administrator grants the dedicated permission.
    "pages": {key: key != "page.live_us" for key in PAGE_PERMISSIONS},
    "actions": {key: False for key in ACTION_PERMISSIONS},
}


class DashboardState:
    def __init__(self, env_file: str) -> None:
        self.env_file = env_file
        self.config = KISConfig.from_env(env_file)
        self.client = KISClient(self.config)
        self.database_url = os.getenv("DATABASE_URL", "")
        self.kiwoom_live_env_file = os.getenv("KIWOOM_LIVE_ENV_FILE", ".env.kiwoom")
        self.initialize_database_schemas()
        self.reconcile_stop = threading.Event()
        self.reconcile_status: dict[str, Any] = {
            "configured": False,
            "enabled": False,
            "running": False,
            "last_run": None,
            "markets": {},
            "error": None,
        }
        self.reconcile_thread: threading.Thread | None = None
        self.start_reconciler()

    def initialize_database_schemas(self) -> None:
        """Apply dashboard-owned schemas once before request handling starts."""
        if not self.database_url:
            return
        store = PaperStore(self.database_url)
        try:
            store.ensure_schema()
        finally:
            store.close()
        conn = auth_conn(self)
        try:
            ensure_auth_schema(conn)
        finally:
            conn.close()
        ensure_live_us_schema(self.database_url)

    def start_reconciler(self) -> None:
        enabled = os.getenv("KIS_AUTO_RECONCILE_ENABLED", "true").strip().lower() in {
            "1", "true", "yes", "on",
        }
        credentials_ready = bool(
            self.config.app_key and self.config.app_secret and self.config.account_no
        )
        if not enabled or self.config.env == "mock" or not credentials_ready or not self.database_url:
            self.reconcile_status["configured"] = enabled
            self.reconcile_status["enabled"] = False
            self.reconcile_status["reason"] = (
                "mock environment" if self.config.env == "mock" else
                "credentials missing" if not credentials_ready else
                "database missing" if not self.database_url else "disabled"
            )
            return
        self.reconcile_status.update({
            "configured": True, "enabled": True, "running": True, "reason": None,
        })
        self.reconcile_thread = threading.Thread(
            target=self._reconcile_loop,
            name="kis-execution-reconciler",
            daemon=True,
        )
        self.reconcile_thread.start()

    def _reconcile_loop(self) -> None:
        interval = max(10, int(os.getenv("KIS_AUTO_RECONCILE_INTERVAL_SECONDS", "30")))
        client = KISClient(self.config)
        while not self.reconcile_stop.is_set():
            market_results: dict[str, Any] = {}
            error: str | None = None
            try:
                ledger = LiveStrategyLedger(self.database_url)
                try:
                    for market in ("KR", "US"):
                        try:
                            raw = (
                                client.domestic_executions(execution="01")
                                if market == "KR"
                                else client.overseas_executions()
                            )
                            market_results[market] = ledger.reconcile_payload(
                                raw,
                                market=market,
                                environment=self.config.env,
                            )
                        except Exception as exc:
                            market_results[market] = {"error": str(exc)}
                finally:
                    ledger.close()
            except Exception as exc:
                error = str(exc)
            self.reconcile_status.update({
                "running": True,
                "last_run": now_kst_iso(),
                "markets": market_results,
                "error": error,
            })
            self.reconcile_stop.wait(interval)
        self.reconcile_status["running"] = False

    def stop_reconciler(self) -> None:
        self.reconcile_stop.set()
        if self.reconcile_thread and self.reconcile_thread.is_alive():
            self.reconcile_thread.join(timeout=5)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Lidy Trade dashboard")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--env-file", default=".env")
    args = parser.parse_args(argv)

    state = DashboardState(args.env_file)
    handler = build_handler(state)
    server = ThreadingHTTPServer((args.host, args.port), handler)
    print(f"Lidy Trade UI running at http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nLidy Trade UI stopped")
    finally:
        server.server_close()
        state.stop_reconciler()
    return 0


def build_handler(state: DashboardState) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            print("%s - %s" % (self.log_date_time_string(), fmt % args))

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            try:
                if parsed.path.startswith("/static/"):
                    self.send_static(parsed.path)
                    return
                if parsed.path in {"/", "/trade", "/trade/us", "/trade/kr", "/live/us", "/live/kr"}:
                    self.send_html(INDEX_HTML)
                elif parsed.path == "/api/auth/me":
                    self.send_json(auth_me(state, self.current_user(state)))
                elif parsed.path == "/api/auth/users":
                    user = self.require_user(state)
                    require_admin(user)
                    self.send_json(auth_users_payload(state))
                elif parsed.path == "/api/portal":
                    user = self.require_user(state)
                    require_permission(user, "page.portal")
                    self.send_json(portal_payload(state, user))
                elif parsed.path == "/api/status":
                    self.require_user(state)
                    self.send_json(status_payload(state))
                elif parsed.path == "/api/system-status":
                    user = self.require_user(state)
                    require_permission(user, "page.portal")
                    self.send_json(system_status_payload(state))
                elif parsed.path == "/api/market-intelligence":
                    self.require_user(state)
                    self.send_json(market_intelligence_payload())
                elif parsed.path == "/api/quote":
                    self.require_user(state)
                    symbol = required_query(query, "symbol").upper()
                    exchange = query.get("exchange", ["NAS"])[0].upper()
                    quote = state.client.quote(symbol, exchange)
                    self.send_json(
                        {
                            "symbol": quote.symbol,
                            "exchange": quote.exchange,
                            "price": str(quote.price) if quote.price is not None else None,
                            "raw": quote.raw,
                            "time": now_kst(),
                        }
                    )
                elif parsed.path == "/api/detail":
                    self.require_user(state)
                    symbol = required_query(query, "symbol").upper()
                    exchange = query.get("exchange", ["NAS"])[0].upper()
                    self.send_json({"output": state.client.price_detail(symbol, exchange), "time": now_kst()})
                elif parsed.path == "/api/minute-chart":
                    self.require_user(state)
                    symbol = required_query(query, "symbol").upper()
                    exchange = query.get("exchange", ["NAS"])[0].upper()
                    interval = int(query.get("interval", ["1"])[0])
                    range_days = int(query.get("range_days", ["7"])[0])
                    self.send_json(minute_chart_payload(state, symbol, exchange, interval, range_days))
                elif parsed.path == "/api/chart":
                    self.require_user(state)
                    symbol = required_query(query, "symbol").upper()
                    exchange = query.get("exchange", ["NAS"])[0].upper()
                    chart_type = query.get("type", ["minute"])[0].lower()
                    limit = int(query.get("limit", ["480"])[0])
                    if limit > 500:
                        self.send_json({
                            "symbol": symbol,
                            "chart_type": chart_type,
                            "provider": "hidden dashboard disabled",
                            "points": [],
                            "disabled": True,
                        })
                    else:
                        self.send_json(chart_payload(state, symbol, exchange, chart_type, limit))
                elif parsed.path == "/api/realtime/latest":
                    self.require_user(state)
                    self.send_json({
                        "time": now_kst(),
                        "provider": "hidden dashboard disabled",
                        "ticks": [],
                        "disabled": True,
                    })
                elif parsed.path == "/api/realtime/bars":
                    self.require_user(state)
                    symbol = required_query(query, "symbol").upper()
                    limit = int(query.get("limit", ["480"])[0])
                    self.send_json(realtime_bars_payload(state, symbol, limit))
                elif parsed.path == "/api/recommendations":
                    self.require_user(state)
                    symbols = query.get("symbols", [""])[0]
                    market = query.get("market", ["US"])[0].upper()
                    self.send_json(recommendations_payload(state, symbols, market))
                elif parsed.path == "/api/custom-symbols":
                    self.require_user(state)
                    self.send_json(custom_symbols_payload())
                elif parsed.path == "/api/paper/status":
                    user = self.require_user(state)
                    market = query.get("market", ["US"])[0].upper()
                    account_ids = account_ids_for_market(state.database_url, visible_account_ids(user), market)
                    self.send_json(
                        paper_status(
                            state,
                            account_ids,
                            market=market,
                            trade_date=query.get("date", [None])[0],
                        )
                    )
                elif parsed.path == "/api/paper/returns":
                    user = self.require_user(state)
                    limit = int(query.get("limit", ["240"])[0])
                    symbol = query.get("symbol", [""])[0].strip().upper()
                    interval = query.get("interval", ["minute"])[0].strip().lower()
                    account_id = query.get("account_id", [""])[0].strip()
                    market = query.get("market", ["US"])[0].upper()
                    trade_date = query.get("date", [None])[0]
                    account_ids = account_ids_for_market(state.database_url, visible_account_ids(user), market)
                    self.send_json(paper_returns(state, limit, symbol or None, interval, account_id or None, account_ids, trade_date=trade_date))
                elif parsed.path == "/api/balance":
                    self.require_user(state)
                    exchange = query.get("exchange", ["NASD"])[0].upper()
                    currency = query.get("currency", ["USD"])[0].upper()
                    self.send_json(state.client.balance(exchange, currency))
                elif parsed.path == "/api/kis/domestic/status":
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic")
                    self.send_json(domestic_api_status(state))
                elif parsed.path == "/api/kis/domestic/quote":
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic")
                    quote = state.client.domestic_quote(required_query(query, "symbol"), query.get("market_division", ["J"])[0])
                    self.send_json({"symbol": quote.symbol, "exchange": quote.exchange, "price": str(quote.price) if quote.price is not None else None, "raw": quote.raw})
                elif parsed.path == "/api/kis/domestic/chart":
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic")
                    self.send_json(state.client.domestic_minute_chart(required_query(query, "symbol"), query.get("hour", [None])[0], query.get("market_division", ["J"])[0]))
                elif parsed.path == "/api/kis/domestic/balance":
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic")
                    self.send_json(state.client.domestic_balance(query.get("after_hours", ["N"])[0]))
                elif parsed.path == "/api/kis/domestic/buyable":
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic")
                    self.send_json(state.client.domestic_buyable(required_query(query, "symbol"), required_query(query, "price"), query.get("order_type", ["01"])[0]))
                elif parsed.path == "/api/kis/domestic/executions":
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic")
                    selected = query.get("start_date", [None])[0]
                    response = state.client.domestic_executions(selected, query.get("end_date", [selected])[0], query.get("symbol", [""])[0], query.get("execution", ["00"])[0])
                    response["trade_dates"] = kis_fill_trade_dates(state.database_url, "KR")
                    self.send_json(response)
                elif parsed.path == "/api/kis/domestic/ledger":
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic")
                    self.send_json(domestic_order_ledger(state.database_url, int(query.get("limit", ["100"])[0]), query.get("date", [None])[0]))
                elif parsed.path == "/api/kis/overseas/status":
                    user = self.require_user(state); require_permission(user, "page.kis_overseas")
                    self.send_json({
                        **status_payload(state),
                        "live_trading_enabled": os.getenv("KIS_LIVE_TRADING_ENABLED", "false").lower() == "true",
                        "websocket": kis_us_websocket_status(),
                        "trade_dates": kis_fill_trade_dates(state.database_url, "US"),
                    })
                elif parsed.path == "/api/kis/overseas/quote":
                    user = self.require_user(state); require_permission(user, "page.kis_overseas")
                    quote = state.client.quote(required_query(query, "symbol"), query.get("exchange", ["NAS"])[0])
                    self.send_json({"symbol": quote.symbol, "exchange": quote.exchange, "price": str(quote.price) if quote.price is not None else None, "raw": quote.raw})
                elif parsed.path == "/api/kis/overseas/chart":
                    user = self.require_user(state); require_permission(user, "page.kis_overseas")
                    self.send_json(state.client.minute_chart(required_query(query, "symbol"), query.get("exchange", ["NAS"])[0]))
                elif parsed.path == "/api/kis/overseas/balance":
                    user = self.require_user(state); require_permission(user, "page.kis_overseas")
                    self.send_json(state.client.balance(query.get("exchange", ["NASD"])[0], "USD"))
                elif parsed.path == "/api/kis/overseas/buyable":
                    user = self.require_user(state); require_permission(user, "page.kis_overseas")
                    self.send_json(state.client.overseas_buyable(required_query(query, "symbol"), required_query(query, "price"), query.get("exchange", ["NASD"])[0]))
                elif parsed.path == "/api/kis/overseas/executions":
                    user = self.require_user(state); require_permission(user, "page.kis_overseas")
                    selected = query.get("start_date", [None])[0]
                    response = state.client.overseas_executions(selected, query.get("end_date", [selected])[0], query.get("exchange", [""])[0], query.get("symbol", [""])[0])
                    response["trade_dates"] = kis_fill_trade_dates(state.database_url, "US")
                    self.send_json(response)
                elif parsed.path == "/api/kis/strategy-ledger":
                    market = query.get("market", ["US"])[0].upper()
                    user = self.require_user(state)
                    require_permission(user, "page.kis_domestic" if market == "KR" else "page.kis_overseas")
                    ledger = LiveStrategyLedger(state.database_url)
                    try:
                        self.send_json(live_strategy_ledger_payload(
                            state,
                            ledger,
                            market=market,
                            fill_limit=int(query.get("limit", ["200"])[0]),
                        ))
                    finally:
                        ledger.close()
                elif parsed.path == "/api/kiwoom/live/us/status":
                    user = self.require_user(state)
                    require_permission(user, "page.live_us")
                    gateway = KiwoomUSLiveGateway(
                        state.database_url, env_file=state.kiwoom_live_env_file
                    )
                    payload = gateway.account_status(
                        force=query.get("force", ["0"])[0] in {"1", "true"}
                    )
                    self.send_json(attach_live_trade_history(payload, state.database_url, "US", query.get("date", [None])[0]))
                elif parsed.path == "/api/kiwoom/live/kr/status":
                    user = self.require_user(state)
                    require_permission(user, "page.live_kr")
                    payload = kiwoom_live_domestic_account_snapshot(
                        force=query.get("force", ["0"])[0] in {"1", "true"}
                    )
                    self.send_json(attach_live_trade_history(payload, state.database_url, "KR", query.get("date", [None])[0]))
                else:
                    self.send_error(HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self.send_exception(exc)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            try:
                body = self.read_json()
                if parsed.path == "/api/auth/signup":
                    self.send_auth_response(state, signup_user(state, body))
                elif parsed.path == "/api/auth/login":
                    self.send_auth_response(state, login_user(state, body))
                elif parsed.path == "/api/auth/logout":
                    logout_user(state, self.session_token())
                    self.send_json({"ok": True}, headers=[expired_session_cookie()])
                elif parsed.path == "/api/auth/password":
                    user = self.require_user(state)
                    self.send_json(
                        change_password(
                            state,
                            user,
                            str(body.get("current_password") or ""),
                            str(body.get("new_password") or ""),
                            self.session_token(),
                        )
                    )
                elif parsed.path == "/api/auth/users":
                    user = self.require_user(state)
                    require_admin(user)
                    self.send_json(update_user_permissions(state, body))
                elif parsed.path == "/api/token":
                    user = self.require_user(state)
                    require_permission(user, "action.issue_token")
                    token = state.client.issue_access_token(force=bool(body.get("force")))
                    self.send_json({"token": token[:12] + "..." + token[-8:], "status": state.client.token_status()})
                elif parsed.path == "/api/custom-symbols":
                    user = self.require_user(state)
                    require_permission(user, "action.custom_symbols")
                    self.send_json(add_custom_symbol(body))
                elif parsed.path == "/api/paper/close":
                    user = self.require_user(state)
                    require_permission(user, "action.close_position")
                    require_owned_account(user, str(body.get("account_id") or ""))
                    self.send_json(close_paper_position(state, body))
                elif parsed.path == "/api/paper/buy":
                    user = self.require_user(state)
                    require_permission(user, "action.order")
                    require_owned_account(user, str(body.get("account_id") or ""))
                    self.send_json(manual_paper_buy(state, body))
                elif parsed.path == "/api/paper/strategy-state":
                    user = self.require_user(state)
                    require_permission(user, "action.strategy_control")
                    require_owned_account(user, str(body.get("account_id") or ""))
                    self.send_json(set_paper_strategy_state(state, body))
                elif parsed.path == "/api/order":
                    user = self.require_user(state)
                    require_permission(user, "action.order")
                    if str(body.get("market", "US")).upper() == "KR":
                        result = state.client.domestic_order(
                            side=str(body.get("side", "buy")),
                            symbol=str(body.get("symbol", "")).upper(),
                            quantity=int(body.get("quantity", 0)),
                            limit_price=str(body.get("limit_price", "")),
                            order_type=str(body.get("order_type", "00")),
                            exchange=str(body.get("exchange", "KRX")).upper(),
                            execute=bool(body.get("execute", False)),
                        )
                    else:
                        result = state.client.order(
                            side=str(body.get("side", "buy")),
                            symbol=str(body.get("symbol", "")).upper(),
                            quantity=int(body.get("quantity", 0)),
                            limit_price=str(body.get("limit_price", "")),
                            exchange=str(body.get("exchange", "NASD")).upper(),
                            order_type=str(body.get("order_type", "00")),
                            execute=bool(body.get("execute", False)),
                        )
                    self.send_json(result)
                elif parsed.path == "/api/kis/domestic/order":
                    user = self.require_user(state)
                    require_permission(user, "action.order")
                    gateway = DomesticOrderGateway(state.database_url, state.client)
                    try:
                        self.send_json(gateway.submit(
                            idempotency_key=str(body.get("idempotency_key") or ""), strategy=str(body.get("strategy") or "manual-ui"),
                            side=str(body.get("side") or "buy"), symbol=str(body.get("symbol") or ""),
                            quantity=int(body.get("quantity") or 0), price=str(body.get("price") or ""),
                            order_type=str(body.get("order_type") or "00"), exchange=str(body.get("exchange") or "KRX"),
                            execute=bool(body.get("execute", False)),
                        ))
                    finally:
                        gateway.close()
                elif parsed.path == "/api/kis/domestic/cancel":
                    user = self.require_user(state)
                    require_permission(user, "action.order")
                    self.send_json(state.client.domestic_cancel_order(
                        original_order_no=str(body.get("order_no") or ""), organization_no=str(body.get("organization_no") or ""),
                        quantity=int(body.get("quantity") or 0), price=str(body.get("price") or "0"),
                        order_type=str(body.get("order_type") or "00"), exchange=str(body.get("exchange") or "KRX"),
                        revise=bool(body.get("revise", False)), all_remaining=bool(body.get("all_remaining", True)),
                        execute=bool(body.get("execute", False)),
                    ))
                elif parsed.path == "/api/kis/overseas/order":
                    user = self.require_user(state); require_permission(user, "action.order")
                    self.send_json(submit_overseas_order(state, body))
                elif parsed.path == "/api/kis/overseas/cancel":
                    user = self.require_user(state); require_permission(user, "action.order")
                    if bool(body.get("execute", False)) and state.config.env == "live" and os.getenv("KIS_LIVE_TRADING_ENABLED", "false").lower() != "true":
                        raise PermissionError("live orders are locked")
                    self.send_json(state.client.overseas_cancel_order(str(body.get("symbol") or ""), str(body.get("order_no") or ""), int(body.get("quantity") or 0), str(body.get("price") or "0"), str(body.get("exchange") or "NASD"), bool(body.get("revise", False)), bool(body.get("execute", False))))
                elif parsed.path == "/api/kis/reconcile":
                    user = self.require_user(state); require_permission(user, "action.order")
                    market = str(body.get("market") or "US").upper()
                    if market not in {"KR", "US"}:
                        raise ValueError("market must be KR or US")
                    payload = (
                        state.client.domestic_executions(execution="01")
                        if market == "KR"
                        else state.client.overseas_executions()
                    )
                    ledger = LiveStrategyLedger(state.database_url)
                    try:
                        result = ledger.reconcile_payload(
                            payload,
                            market=market,
                            environment=state.config.env,
                        )
                        result["ledger"] = live_strategy_ledger_payload(
                            state, ledger, market=market, fill_limit=200
                        )
                        self.send_json(result)
                    finally:
                        ledger.close()
                elif parsed.path == "/api/kis/fees":
                    user = self.require_user(state); require_permission(user, "action.order")
                    market = str(body.get("market") or "US").upper()
                    ledger = LiveStrategyLedger(state.database_url)
                    try:
                        ledger.set_actual_order_costs(
                            environment=state.config.env,
                            market=market,
                            order_no=str(body.get("order_no") or "").strip(),
                            fee=Decimal(str(body.get("fee") or "0")),
                            tax=Decimal(str(body.get("tax") or "0")),
                        )
                        self.send_json({
                            "ok": True,
                            "ledger": live_strategy_ledger_payload(
                                state, ledger, market=market, fill_limit=200
                            ),
                        })
                    finally:
                        ledger.close()
                elif parsed.path == "/api/kiwoom/live/us/order":
                    user = self.require_user(state)
                    require_permission(user, "action.live_us_order")
                    gateway = KiwoomUSLiveGateway(
                        state.database_url, env_file=state.kiwoom_live_env_file
                    )
                    self.send_json(gateway.submit_order(
                        idempotency_key=str(body.get("idempotency_key") or ""),
                        username=str(user.get("username") or "unknown"),
                        side=str(body.get("side") or ""),
                        symbol=str(body.get("symbol") or ""),
                        exchange=str(body.get("exchange") or ""),
                        quantity=body.get("quantity"),
                        order_type=str(body.get("order_type") or "LIMIT"),
                        price=body.get("price"),
                        execute=bool(body.get("execute", False)),
                        confirmation=str(body.get("confirmation") or ""),
                    ))
                elif parsed.path == "/api/kiwoom/live/us/cancel":
                    user = self.require_user(state)
                    require_permission(user, "action.live_us_order")
                    gateway = KiwoomUSLiveGateway(
                        state.database_url, env_file=state.kiwoom_live_env_file
                    )
                    self.send_json(gateway.cancel_order(
                        idempotency_key=str(body.get("idempotency_key") or ""),
                        username=str(user.get("username") or "unknown"),
                        order_no=str(body.get("order_no") or ""),
                        symbol=str(body.get("symbol") or ""),
                        exchange=str(body.get("exchange") or ""),
                        execute=bool(body.get("execute", False)),
                        confirmation=str(body.get("confirmation") or ""),
                    ))
                else:
                    self.send_error(HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self.send_exception(exc)

        def do_DELETE(self) -> None:
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            try:
                if parsed.path == "/api/custom-symbols":
                    user = self.require_user(state)
                    require_permission(user, "action.custom_symbols")
                    symbol = query.get("symbol", [""])[0]
                    self.send_json(delete_custom_symbol(symbol))
                else:
                    self.send_error(HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self.send_exception(exc)

        def read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("content-length", "0"))
            if length == 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            return json.loads(raw)

        def current_user(self, state: DashboardState) -> dict[str, Any] | None:
            return current_user(state, self.session_token())

        def require_user(self, state: DashboardState) -> dict[str, Any]:
            user = self.current_user(state)
            if user is None:
                raise AuthError("Login required")
            return user

        def session_token(self) -> str:
            cookies = self.headers.get("cookie", "")
            for part in cookies.split(";"):
                if "=" not in part:
                    continue
                key, value = part.strip().split("=", 1)
                if key == SESSION_COOKIE:
                    return value
            return ""

        def send_auth_response(self, state: DashboardState, payload: dict[str, Any]) -> None:
            self.send_json(payload["body"], headers=[session_cookie(payload["token"], payload["remember"])])

        def send_static(self, path: str) -> None:
            relative = path.removeprefix("/static/").strip("/")
            if not relative or ".." in Path(relative).parts:
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            file_path = STATIC_DIR / relative
            if not file_path.is_file():
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            data = file_path.read_bytes()
            content_type = mimetypes.guess_type(str(file_path))[0] or "application/octet-stream"
            self.send_response(200)
            self.send_header("content-type", content_type)
            self.send_header("cache-control", "no-store")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def send_json(self, payload: Any, status: int = 200, headers: list[str] | None = None) -> None:
            data = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header("cache-control", "no-store")
            for header in headers or []:
                name, value = header.split(":", 1)
                self.send_header(name.strip(), value.strip())
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def send_html(self, html: str) -> None:
            data = html.encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "text/html; charset=utf-8")
            self.send_header("cache-control", "no-store")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def send_exception(self, exc: Exception) -> None:
            if isinstance(exc, AuthError):
                status = exc.status
            else:
                status = 400 if isinstance(exc, (ValueError, KISError, KeyError, PermissionError)) else 500
            self.send_json({"error": str(exc), "type": exc.__class__.__name__}, status)

    return Handler


def required_query(query: dict[str, list[str]], key: str) -> str:
    value = query.get(key, [""])[0].strip()
    if not value:
        raise ValueError(f"Missing query parameter: {key}")
    return value


class AuthError(Exception):
    def __init__(self, message: str, status: int = 401) -> None:
        super().__init__(message)
        self.status = status


def auth_conn(state: DashboardState):
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    parsed = urlparse(state.database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    conn.autocommit = True
    return conn


def ensure_auth_schema(conn: Any) -> None:
    cur = conn.cursor()
    try:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app_users (
                id BIGSERIAL PRIMARY KEY,
                username TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'user',
                permissions JSONB NOT NULL DEFAULT '{}'::jsonb,
                active BOOLEAN NOT NULL DEFAULT true,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app_sessions (
                token_hash TEXT PRIMARY KEY,
                user_id BIGINT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
                expires_at TIMESTAMPTZ NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app_user_accounts (
                user_id BIGINT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
                account_id TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (user_id, account_id)
            )
            """
        )
        cur.execute(
            """
            INSERT INTO app_user_accounts (user_id, account_id)
            SELECT u.id, a.account_id
            FROM app_users u
            CROSS JOIN paper_accounts a
            WHERE u.username = 'lidy'
              AND a.account_id IN (
                'paper-scalp', 'paper-trend', 'paper-conservative', 'paper-breakout',
                'kr-paper-scalp', 'kr-paper-trend', 'kr-paper-conservative', 'kr-paper-breakout'
              )
            ON CONFLICT DO NOTHING
            """
        )
        cur.execute(
            "DELETE FROM app_user_accounts WHERE account_id IN ('paper-pullback', 'kr-paper-pullback')"
        )
    finally:
        cur.close()


def signup_user(state: DashboardState, body: dict[str, Any]) -> dict[str, Any]:
    username = normalize_username(str(body.get("username", "")))
    password = str(body.get("password", ""))
    remember = bool(body.get("remember", True))
    validate_credentials(username, password)
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*) FROM app_users")
            is_first = int(cur.fetchone()[0]) == 0
            role = "admin" if is_first else "user"
            permissions = admin_permissions() if is_first else DEFAULT_USER_PERMISSIONS
            cur.execute(
                """
                INSERT INTO app_users (username, password_hash, role, permissions)
                VALUES (%s, %s, %s, %s::jsonb)
                RETURNING id, username, role, permissions, active, created_at, updated_at
                """,
                (username, hash_password(password), role, json.dumps(permissions)),
            )
            user = attach_user_accounts(conn, user_payload(cur.fetchone()))
        finally:
            cur.close()
        token = create_session(conn, int(user["id"]), remember)
        return {"token": token, "remember": remember, "body": {"user": user, "first_admin": is_first}}
    finally:
        conn.close()


def login_user(state: DashboardState, body: dict[str, Any]) -> dict[str, Any]:
    username = normalize_username(str(body.get("username", "")))
    password = str(body.get("password", ""))
    remember = bool(body.get("remember", True))
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT id, username, password_hash, role, permissions, active, created_at, updated_at FROM app_users WHERE username = %s",
                (username,),
            )
            row = cur.fetchone()
            if row is None or not row[5] or not verify_password(password, str(row[2])):
                raise AuthError("Invalid username or password", 401)
            user = attach_user_accounts(conn, user_payload((row[0], row[1], row[3], row[4], row[5], row[6], row[7])))
        finally:
            cur.close()
        token = create_session(conn, int(user["id"]), remember)
        return {"token": token, "remember": remember, "body": {"user": user}}
    finally:
        conn.close()


def change_password(
    state: DashboardState,
    user: dict[str, Any],
    current_password: str,
    new_password: str,
    current_session_token: str = "",
) -> dict[str, Any]:
    """Change the signed-in user's password and revoke other sessions."""
    username = normalize_username(str(user.get("username") or ""))
    if not current_password:
        raise AuthError("Current password is required", 400)
    validate_credentials(username, new_password)
    if current_password == new_password:
        raise ValueError("New password must be different from the current password")
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT password_hash FROM app_users WHERE id = %s AND active = true",
                (int(user["id"]),),
            )
            row = cur.fetchone()
            if row is None or not verify_password(current_password, str(row[0])):
                raise AuthError("Current password is incorrect", 400)
            cur.execute(
                "UPDATE app_users SET password_hash = %s, updated_at = %s WHERE id = %s",
                (hash_password(new_password), datetime.now(KST), int(user["id"])),
            )
            # Keep the browser that performed the change signed in while
            # invalidating every other browser/device session.
            if current_session_token:
                cur.execute(
                    "DELETE FROM app_sessions WHERE user_id = %s AND token_hash <> %s",
                    (int(user["id"]), token_hash(current_session_token)),
                )
            else:
                cur.execute("DELETE FROM app_sessions WHERE user_id = %s", (int(user["id"]),))
        finally:
            cur.close()
        return {"ok": True, "message": "Password changed"}
    finally:
        conn.close()


def logout_user(state: DashboardState, token: str) -> None:
    if not token:
        return
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute("DELETE FROM app_sessions WHERE token_hash = %s", (token_hash(token),))
        finally:
            cur.close()
    finally:
        conn.close()


def current_user(state: DashboardState, token: str) -> dict[str, Any] | None:
    if not token:
        return None
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute("DELETE FROM app_sessions WHERE expires_at <= %s", (datetime.now(KST),))
            cur.execute(
                """
                SELECT u.id, u.username, u.role, u.permissions, u.active, u.created_at, u.updated_at
                FROM app_sessions s
                JOIN app_users u ON u.id = s.user_id
                WHERE s.token_hash = %s AND s.expires_at > %s AND u.active = true
                """,
                (token_hash(token), datetime.now(KST)),
            )
            row = cur.fetchone()
            return attach_user_accounts(conn, user_payload(row)) if row else None
        finally:
            cur.close()
    finally:
        conn.close()


def auth_me(state: DashboardState, user: dict[str, Any] | None) -> dict[str, Any]:
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*) FROM app_users")
            user_count = int(cur.fetchone()[0])
        finally:
            cur.close()
    finally:
        conn.close()
    return {
        "authenticated": user is not None,
        "needs_signup": user_count == 0,
        "user": user,
        "pages": PAGE_PERMISSIONS,
        "actions": ACTION_PERMISSIONS,
    }


def auth_users_payload(state: DashboardState) -> dict[str, Any]:
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                """
                SELECT id, username, role, permissions, active, created_at, updated_at
                FROM app_users
                ORDER BY id
                """
            )
            users = [attach_user_accounts(conn, user_payload(row)) for row in cur.fetchall()]
        finally:
            cur.close()
    finally:
        conn.close()
    return {"users": users, "pages": PAGE_PERMISSIONS, "actions": ACTION_PERMISSIONS}


def update_user_permissions(state: DashboardState, body: dict[str, Any]) -> dict[str, Any]:
    user_id = int(body.get("id") or 0)
    role = str(body.get("role") or "user").strip().lower()
    active = bool(body.get("active", True))
    permissions = sanitize_permissions(body.get("permissions") or DEFAULT_USER_PERMISSIONS)
    if role not in {"admin", "user"}:
        raise ValueError("role must be admin or user")
    if role == "admin":
        permissions = admin_permissions()
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE app_users
                SET role = %s, permissions = %s::jsonb, active = %s, updated_at = %s
                WHERE id = %s
                RETURNING id, username, role, permissions, active, created_at, updated_at
                """,
                (role, json.dumps(permissions), active, datetime.now(KST), user_id),
            )
            row = cur.fetchone()
            if row is None:
                raise ValueError("user not found")
            return {"user": attach_user_accounts(conn, user_payload(row))}
        finally:
            cur.close()
    finally:
        conn.close()


def create_session(conn: Any, user_id: int, remember: bool) -> str:
    token = secrets.token_urlsafe(32)
    days = REMEMBER_SESSION_DAYS if remember else SESSION_DAYS
    cur = conn.cursor()
    try:
        cur.execute(
            "INSERT INTO app_sessions (token_hash, user_id, expires_at) VALUES (%s, %s, %s)",
            (token_hash(token), user_id, datetime.now(KST) + timedelta(days=days)),
        )
    finally:
        cur.close()
    return token


def session_cookie(token: str, remember: bool) -> str:
    max_age = (REMEMBER_SESSION_DAYS if remember else SESSION_DAYS) * 24 * 60 * 60
    return f"Set-Cookie: {SESSION_COOKIE}={token}; Path=/; Max-Age={max_age}; SameSite=Lax; HttpOnly"


def expired_session_cookie() -> str:
    return f"Set-Cookie: {SESSION_COOKIE}=; Path=/; Max-Age=0; SameSite=Lax; HttpOnly"


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def normalize_username(username: str) -> str:
    return username.strip().lower()


def validate_credentials(username: str, password: str) -> None:
    if not re.fullmatch(r"[a-z0-9_.@-]{3,40}", username):
        raise ValueError("username must be 3-40 characters")
    if len(password) < 8:
        raise ValueError("password must be at least 8 characters")


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 180_000)
    return "pbkdf2_sha256$180000$" + base64.b64encode(salt).decode("ascii") + "$" + base64.b64encode(digest).decode("ascii")


def verify_password(password: str, stored: str) -> bool:
    try:
        algorithm, rounds_raw, salt_raw, digest_raw = stored.split("$", 3)
        if algorithm != "pbkdf2_sha256":
            return False
        salt = base64.b64decode(salt_raw)
        expected = base64.b64decode(digest_raw)
        digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, int(rounds_raw))
        return hmac.compare_digest(digest, expected)
    except Exception:
        return False


def admin_permissions() -> dict[str, dict[str, bool]]:
    return {
        "pages": {key: True for key in PAGE_PERMISSIONS},
        "actions": {key: True for key in ACTION_PERMISSIONS},
    }


def sanitize_permissions(raw: Any) -> dict[str, dict[str, bool]]:
    raw = raw if isinstance(raw, dict) else {}
    pages = raw.get("pages") if isinstance(raw.get("pages"), dict) else {}
    actions = raw.get("actions") if isinstance(raw.get("actions"), dict) else {}
    return {
        "pages": {key: bool(pages.get(key, DEFAULT_USER_PERMISSIONS["pages"].get(key, False))) for key in PAGE_PERMISSIONS},
        "actions": {key: bool(actions.get(key, False)) for key in ACTION_PERMISSIONS},
    }


def user_payload(row: Any) -> dict[str, Any]:
    permissions = row[3] or {}
    if isinstance(permissions, str):
        permissions = json.loads(permissions)
    payload = {
        "id": int(row[0]),
        "username": row[1],
        "role": row[2],
        "permissions": admin_permissions() if row[2] == "admin" else sanitize_permissions(permissions),
        "active": bool(row[4]),
        "created_at": row[5].isoformat() if row[5] else None,
        "updated_at": row[6].isoformat() if row[6] else None,
    }
    return payload


def attach_user_accounts(conn: Any, user: dict[str, Any]) -> dict[str, Any]:
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT account_id FROM app_user_accounts WHERE user_id = %s ORDER BY account_id",
            (int(user["id"]),),
        )
        account_ids = [row[0] for row in cur.fetchall()]
    finally:
        cur.close()
    return {**user, "account_ids": account_ids, "has_accounts": bool(account_ids)}


def require_permission(user: dict[str, Any], permission: str) -> None:
    if user.get("role") == "admin":
        return
    permissions = user.get("permissions") or {}
    group = "pages" if permission.startswith("page.") else "actions"
    if not bool((permissions.get(group) or {}).get(permission)):
        raise AuthError("Permission denied", 403)


def require_admin(user: dict[str, Any]) -> None:
    if user.get("role") != "admin":
        raise AuthError("Administrator access required", 403)


def visible_account_ids(user: dict[str, Any]) -> list[str]:
    return list(user.get("account_ids") or [])


def require_owned_account(user: dict[str, Any], account_id: str) -> None:
    if account_id not in visible_account_ids(user):
        raise AuthError("Account access denied", 403)


def kiwoom_number(value: Any) -> float:
    text = str(value or "0").strip().replace(",", "")
    try:
        return float(Decimal(text))
    except Exception:
        return 0.0


def kiwoom_domestic_symbol(code: str) -> str:
    normalized = code.replace("_AL", "").replace("_NX", "").strip().upper()
    if normalized.startswith("A") and len(normalized) == 7:
        normalized = normalized[1:]
    for target in KOREA_FIXED_TARGETS:
        if str(target.get("code") or "").upper() == normalized:
            return str(target["symbol"]).upper()
    return normalized


def kiwoom_domestic_execution_trades(payload: dict[str, Any]) -> list[dict[str, Any]]:
    trades: list[dict[str, Any]] = []
    today = datetime.now(KST)
    for row in payload.get("cntr") or []:
        if not isinstance(row, dict):
            continue
        side_label = str(row.get("io_tp_nm") or "")
        side = "BUY" if "매수" in side_label else "SELL" if "매도" in side_label else ""
        quantity = kiwoom_number(row.get("cntr_qty") or row.get("ord_qty"))
        price = kiwoom_number(row.get("cntr_pric") or row.get("ord_pric"))
        if not side or quantity <= 0 or price <= 0:
            continue
        raw_time = "".join(character for character in str(row.get("ord_tm") or "") if character.isdigit())
        if len(raw_time) >= 6:
            timestamp = today.replace(
                hour=int(raw_time[:2]),
                minute=int(raw_time[2:4]),
                second=int(raw_time[4:6]),
                microsecond=0,
            )
        else:
            timestamp = today
        order_no = str(row.get("ord_no") or "").strip()
        trades.append(
            {
                "account_id": "kiwoom-mock-broker",
                "broker_trade": True,
                "order_no": order_no,
                "time": timestamp.isoformat(),
                "side": side,
                "symbol": kiwoom_domestic_symbol(str(row.get("stk_cd") or "")),
                "name": str(row.get("stk_nm") or row.get("stk_cd") or ""),
                "qty": quantity,
                "price": price,
                "notional": quantity * price,
                "realized_pnl": None,
                "entry_price": None,
                "exit_price": price if side == "SELL" else None,
                "reason": f"키움 모의계좌 체결{f' · 주문 {order_no}' if order_no else ''}",
                "commission": kiwoom_number(row.get("tdy_trde_cmsn")),
                "tax": kiwoom_number(row.get("tdy_trde_tax")),
            }
        )

    # ka10076 returns independent fill rows (normally newest first) and does
    # not include the entry price on a sell. Rebuild today's inventory in
    # chronological order so each closing fill carries the weighted-average
    # price of its preceding broker buy fills.
    inventory: dict[str, dict[str, float]] = {}
    chronological = sorted(
        trades,
        key=lambda row: (
            row["time"],
            0 if row["side"] == "BUY" else 1,
            row.get("order_no") or "",
        ),
    )
    for trade in chronological:
        symbol = str(trade["symbol"])
        quantity = float(trade["qty"])
        price = float(trade["price"])
        position = inventory.setdefault(
            symbol,
            {"quantity": 0.0, "cost": 0.0, "commission": 0.0},
        )
        if trade["side"] == "BUY":
            position["quantity"] += quantity
            position["cost"] += quantity * price
            position["commission"] += float(trade["commission"])
            continue
        held_quantity = position["quantity"]
        if held_quantity + 1e-9 < quantity or held_quantity <= 0:
            continue
        average_entry = position["cost"] / held_quantity
        matched_cost = average_entry * quantity
        matched_buy_commission = position["commission"] * quantity / held_quantity
        cost_basis = matched_cost + matched_buy_commission
        exit_cost = float(trade["commission"]) + float(trade["tax"])
        realized_pnl = quantity * price - cost_basis - exit_cost
        trade["entry_price"] = average_entry
        trade["entry_commission"] = matched_buy_commission
        trade["cost_basis"] = cost_basis
        trade["realized_pnl"] = realized_pnl
        trade["return_pct"] = realized_pnl / cost_basis * 100 if cost_basis > 0 else None
        position["quantity"] = max(0.0, held_quantity - quantity)
        position["cost"] = max(0.0, position["cost"] - matched_cost)
        position["commission"] = max(
            0.0,
            position["commission"] - matched_buy_commission,
        )
        if position["quantity"] <= 1e-9:
            position["quantity"] = 0.0
            position["cost"] = 0.0
            position["commission"] = 0.0
    return sorted(trades, key=lambda row: row["time"], reverse=True)


def build_kiwoom_mock_account_snapshot(
    deposit: dict[str, Any],
    balance: dict[str, Any],
    *,
    starting_equity: float | None = None,
) -> dict[str, Any]:
    positions = []
    for row in balance.get("acnt_evlt_remn_indv_tot") or []:
        code = str(row.get("stk_cd") or row.get("pdno") or "")
        positions.append(
            {
                "symbol": kiwoom_domestic_symbol(code),
                "name": str(row.get("stk_nm") or code),
                "quantity": kiwoom_number(row.get("rmnd_qty") or row.get("hldg_qty")),
                "avg_price": kiwoom_number(row.get("pur_pric") or row.get("avg_prc")),
                "current_price": kiwoom_number(row.get("cur_prc")),
                "market_value": kiwoom_number(row.get("evlt_amt")),
                "unrealized_pnl": kiwoom_number(row.get("evltv_prft") or row.get("evlt_pl")),
                "return_pct": kiwoom_number(row.get("prft_rt")),
            }
        )
    equity = kiwoom_number(balance.get("prsm_dpst_aset_amt"))
    position_value = kiwoom_number(balance.get("tot_evlt_amt"))
    unrealized_pnl = kiwoom_number(balance.get("tot_evlt_pl"))
    orderable_cash = kiwoom_number(deposit.get("ord_alow_amt"))
    if deposit.get("ord_alow_amt") in (None, ""):
        orderable_cash = max(0.0, equity - position_value)
    capital_basis = float(starting_equity or 0) or kiwoom_number(deposit.get("entr"))
    if capital_basis <= 0:
        capital_basis = equity - unrealized_pnl
    total_pnl = equity - capital_basis
    realized_pnl = total_pnl - unrealized_pnl
    return {
        "connected": True,
        "broker": "KIWOOM",
        "environment": "mock",
        "balance_source": "Kiwoom REST kt00001/kt00018",
        "time": now_kst(),
        # Cash in the trading summary means funds available for a new order,
        # not the pre-settlement deposit (`entr`) that still includes purchases.
        "cash": orderable_cash,
        "orderable_cash": orderable_cash,
        "deposit_balance": kiwoom_number(deposit.get("entr")),
        "settled_cash": kiwoom_number(deposit.get("d2_entra")),
        "equity": equity,
        "position_value": position_value,
        "purchase_value": kiwoom_number(balance.get("tot_pur_amt")),
        "starting_equity": capital_basis,
        "realized_pnl": realized_pnl,
        "unrealized_pnl": unrealized_pnl,
        "total_pnl": total_pnl,
        "return_pct": (total_pnl / capital_basis * 100) if capital_basis else 0.0,
        "broker_return_pct": kiwoom_number(balance.get("tot_prft_rt")),
        "positions": positions,
    }


def stable_broker_trades(
    trades: list[dict[str, Any]] | None,
    cached_payload: dict[str, Any] | None,
    market: str,
    *,
    reference: datetime | None = None,
) -> tuple[list[dict[str, Any]], str, bool]:
    """Keep the last non-empty broker execution snapshot within one session day.

    Kiwoom execution TRs occasionally return an error or an empty list under
    flow control even though the day's fills still exist. Replacing a valid
    cached list with that transient empty response makes the transaction table
    flicker or disappear. A market-date boundary still clears the cache, so a
    prior trading day's rows cannot leak into the next day's display.
    """
    normalized_market = str(market or "").upper()
    zone = KST if normalized_market == "KR" else ET
    current = reference or datetime.now(zone)
    session_date = current.astimezone(zone).date().isoformat()
    current_trades = list(trades or [])
    if current_trades:
        return current_trades, session_date, False
    cached = cached_payload or {}
    cached_trades = list(cached.get("trades") or [])
    if cached_trades and str(cached.get("trades_session_date") or "") == session_date:
        return cached_trades, session_date, True
    return [], session_date, False


def read_domestic_execution_cache(*, max_age_seconds: float = 30.0) -> dict[str, Any] | None:
    path = Path(
        os.getenv(
            "KIWOOM_MOCK_EXECUTION_CACHE_FILE",
            "logs/kiwoom-domestic-executions.json",
        )
    ).expanduser()
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if str(payload.get("session_date") or "") != datetime.now(KST).date().isoformat():
            return None
        updated_at = datetime.fromisoformat(str(payload.get("updated_at") or ""))
        if updated_at.tzinfo is None:
            updated_at = updated_at.replace(tzinfo=KST)
        age = (datetime.now(KST) - updated_at.astimezone(KST)).total_seconds()
        if age < -5 or age > max_age_seconds:
            return None
        rows = payload.get("cntr") or []
        if not isinstance(rows, list):
            return None
        return {"cntr": rows, "return_code": 0, "return_msg": "executor execution cache"}
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None


def kiwoom_mock_account_snapshot(*, force: bool = False) -> dict[str, Any]:
    global _KIWOOM_ACCOUNT_CACHE
    current = time.monotonic()
    with _KIWOOM_ACCOUNT_LOCK:
        if (
            not force
            and _KIWOOM_ACCOUNT_CACHE is not None
            and current - _KIWOOM_ACCOUNT_CACHE[0] < KIWOOM_ACCOUNT_CACHE_SECONDS
        ):
            return dict(_KIWOOM_ACCOUNT_CACHE[1])
        try:
            env_file = os.getenv("KIWOOM_MOCK_ENV_FILE", ".env.kiwoom.mock")
            config = KiwoomRestConfig.from_env(env_file)
            if config.mode != "mock":
                raise ValueError("Kiwoom account balance requires mock mode")
            client = KiwoomRestClient(config)
            account_check = verify_expected_account(client)
            if not account_check["matches"]:
                payload = {
                    "connected": False,
                    "account_ready": False,
                    "account_mismatch": True,
                    "broker": "KIWOOM",
                    "environment": "mock",
                    "balance_source": "Kiwoom REST ka00001",
                    "time": now_kst(),
                    "expected_account": account_check["expected_masked"],
                    "actual_account": account_check["actual_masked"],
                    "error": (
                        f"HTS {account_check['expected_masked']} / "
                        f"REST {account_check['actual_masked']} 계좌 불일치"
                    ),
                    "positions": [],
                }
                _KIWOOM_ACCOUNT_CACHE = (current, payload)
                return dict(payload)
            deposit = client.domestic_deposit("3")
            balance = client.domestic_balance("KRX")
            configured_starting_equity = kiwoom_number(config.starting_equity)
            payload = build_kiwoom_mock_account_snapshot(
                deposit,
                balance,
                starting_equity=configured_starting_equity or None,
            )
            execution_error = ""
            try:
                execution_payload = read_domestic_execution_cache()
                if execution_payload is None:
                    execution_payload = client.domestic_executions()
                current_trades = kiwoom_domestic_execution_trades(execution_payload)
            except Exception as exc:
                current_trades = []
                execution_error = str(exc)[:300]
            stable_trades, trades_session_date, trades_stale = stable_broker_trades(
                current_trades,
                _KIWOOM_ACCOUNT_CACHE[1] if _KIWOOM_ACCOUNT_CACHE else None,
                "KR",
            )
            payload["trades"] = stable_trades
            payload["trades_session_date"] = trades_session_date
            if execution_error:
                payload["trades_error"] = execution_error
            if trades_stale:
                payload["trades_stale"] = True
            payload["account_ready"] = True
            payload["account_mismatch"] = False
            payload["actual_account"] = account_check["actual_masked"]
        except Exception as exc:
            if _KIWOOM_ACCOUNT_CACHE and _KIWOOM_ACCOUNT_CACHE[1].get("connected"):
                payload = {
                    **_KIWOOM_ACCOUNT_CACHE[1],
                    "stale": True,
                    "error": str(exc)[:300],
                }
            else:
                payload = {
                    "connected": False,
                    "broker": "KIWOOM",
                    "environment": "mock",
                    "time": now_kst(),
                    "error": str(exc)[:300],
                    "positions": [],
                }
        _KIWOOM_ACCOUNT_CACHE = (current, payload)
        return dict(payload)


def kiwoom_live_domestic_account_snapshot(*, force: bool = False) -> dict[str, Any]:
    """Read the linked Kiwoom live domestic account for the read-only UI.

    This endpoint deliberately has no order capability.  Balance and
    execution rows come directly from Kiwoom's REST account APIs and are kept
    separate from the paper/mock account snapshots.
    """
    global _KIWOOM_KR_LIVE_ACCOUNT_CACHE
    current = time.monotonic()
    with _KIWOOM_KR_LIVE_ACCOUNT_LOCK:
        if (
            not force
            and _KIWOOM_KR_LIVE_ACCOUNT_CACHE is not None
            and current - _KIWOOM_KR_LIVE_ACCOUNT_CACHE[0] < KIWOOM_ACCOUNT_CACHE_SECONDS
        ):
            return dict(_KIWOOM_KR_LIVE_ACCOUNT_CACHE[1])
        try:
            env_file = os.getenv("KIWOOM_LIVE_ENV_FILE", ".env.kiwoom")
            config = KiwoomRestConfig.from_env(env_file)
            if config.mode != "live":
                raise ValueError("Kiwoom domestic live account requires KIWOOM_MODE=live")
            client = KiwoomRestClient(config)
            account_check = verify_expected_account(client)
            if not account_check["matches"]:
                payload = {
                    "connected": False,
                    "account_ready": False,
                    "account_mismatch": True,
                    "broker": "KIWOOM",
                    "environment": "live",
                    "market": "KR",
                    "currency": "KRW",
                    "time": now_kst(),
                    "account": account_check["actual_masked"],
                    "expected_account": account_check["expected_masked"],
                    "error": (
                        f"설정 {account_check['expected_masked']} / "
                        f"연결 {account_check['actual_masked']} 계좌 불일치"
                    ),
                    "positions": [],
                    "trades": [],
                }
                _KIWOOM_KR_LIVE_ACCOUNT_CACHE = (current, payload)
                return dict(payload)
            deposit = client.domestic_deposit("3")
            balance = client.domestic_balance("KRX")
            payload = build_kiwoom_mock_account_snapshot(deposit, balance)
            payload.update(
                {
                    "environment": "live",
                    "market": "KR",
                    "currency": "KRW",
                    "balance_source": "Kiwoom REST ka00001/kt00001/kt00018",
                    "account": account_check["actual_masked"],
                    "expected_account": account_check["expected_masked"],
                    "account_ready": True,
                    "account_mismatch": False,
                    "live_trading_enabled": bool(config.live_trading_enabled),
                }
            )
            # These values come from different Kiwoom TRs and intentionally do
            # not add up to one another: ``entr`` is the broker's current
            # deposit figure, ``d2_entra`` is the estimated post-settlement
            # cash, and ``ord_alow_amt`` is the amount immediately available
            # for a new cash order. Keep the reconciliation explicit so the UI
            # never implies they are interchangeable.
            settled_cash = float(payload.get("settled_cash") or 0)
            orderable_cash = float(payload.get("orderable_cash") or 0)
            equity = float(payload.get("equity") or 0)
            position_value = float(payload.get("position_value") or 0)
            payload["account_reconciliation"] = {
                "equity_source": "kt00018.prsm_dpst_aset_amt",
                "position_value_source": "kt00018.tot_evlt_amt",
                "deposit_source": "kt00001.entr",
                "settled_cash_source": "kt00001.d2_entra",
                "orderable_source": "kt00001.ord_alow_amt",
                "cash_after_positions": equity - position_value,
                "settlement_cash_gap": settled_cash - orderable_cash,
                "equity_cash_gap": equity - position_value - settled_cash,
            }
            try:
                execution_payload = client.domestic_executions()
                trades = kiwoom_domestic_execution_trades(execution_payload)
                payload["trades"] = [
                    {
                        **trade,
                        "reason": str(trade.get("reason") or "").replace(
                            "키움 모의계좌", "키움 실계좌"
                        ),
                    }
                    for trade in trades
                ]
                payload["trades_session_date"] = datetime.now(KST).date().isoformat()
            except Exception as exc:
                payload["trades"] = []
                payload["trades_error"] = str(exc)[:300]
            payload["time"] = now_kst()
        except Exception as exc:
            if _KIWOOM_KR_LIVE_ACCOUNT_CACHE and _KIWOOM_KR_LIVE_ACCOUNT_CACHE[1].get("connected"):
                payload = {
                    **_KIWOOM_KR_LIVE_ACCOUNT_CACHE[1],
                    "stale": True,
                    "error": str(exc)[:300],
                    "time": now_kst(),
                }
            else:
                payload = {
                    "connected": False,
                    "account_ready": False,
                    "account_mismatch": False,
                    "broker": "KIWOOM",
                    "environment": "live",
                    "market": "KR",
                    "currency": "KRW",
                    "time": now_kst(),
                    "error": str(exc)[:300],
                    "positions": [],
                    "trades": [],
                }
        _KIWOOM_KR_LIVE_ACCOUNT_CACHE = (current, payload)
        return dict(payload)


def kiwoom_us_ledger_realized_pnl(database_url: str) -> Decimal | None:
    """Rebuild cumulative US mock realized P/L from filled broker orders.

    Kiwoom's overseas execution TR is limited to the current day. The local
    mock-order ledger retains the fill response, so it is the durable source
    for prior-session realized P/L after the TR rolls over. ``None`` means the
    ledger could not be read; callers should keep the broker snapshot intact.
    """
    if not database_url:
        return None
    parsed = urlparse(database_url)
    conn = None
    cur = None
    try:
        conn = pg8000.dbapi.connect(
            user=parsed.username,
            password=parsed.password,
            host=parsed.hostname,
            port=parsed.port or 5432,
            database=parsed.path.lstrip("/"),
        )
        cur = conn.cursor()
        cur.execute(
            """
            SELECT side,symbol,COALESCE(original_quantity,quantity),filled_quantity,
                   reference_price,status,response,created_at,id
            FROM kiwoom_us_mock_order_ledger
            WHERE status IN ('FILLED','PARTIAL','PARTIALLY_FILLED')
            ORDER BY created_at,id
            """
        )
        rows = cur.fetchall()
    except Exception:
        return None
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()

    return broker_ledger_realized_pnl(
        [
            {
                "side": row[0],
                "symbol": row[1],
                "original_quantity": row[2],
                "filled_quantity": row[3],
                "reference_price": row[4],
                "status": row[5],
                "response": row[6] if isinstance(row[6], dict) else {},
            }
            for row in rows
        ]
    )


def reconcile_kiwoom_us_account_metrics(
    account: dict[str, Any],
    cumulative_realized_pnl: Decimal | None,
) -> dict[str, Any]:
    """Apply one capital/P&L basis and expose the cash reconciliation gap."""
    if cumulative_realized_pnl is not None:
        account["realized_pnl"] = cumulative_realized_pnl
    realized_pnl = Decimal(str(account.get("realized_pnl") or 0))
    unrealized_pnl = Decimal(str(account.get("unrealized_pnl") or 0))
    starting_equity = Decimal(str(account.get("starting_equity") or 0))
    orderable_cash = Decimal(str(account.get("cash") or 0))
    position_value = Decimal(str(account.get("position_value") or 0))
    total_pnl = realized_pnl + unrealized_pnl
    equity = starting_equity + total_pnl
    account.update(
        {
            "realized_pnl": realized_pnl,
            "unrealized_pnl": unrealized_pnl,
            "total_pnl": total_pnl,
            "equity": equity,
            "return_pct": total_pnl / starting_equity * 100 if starting_equity else Decimal("0"),
            "settlement_pending": equity - orderable_cash - position_value,
            "settlement_pending_estimated": True,
        }
    )
    return account


def kiwoom_us_mock_account_snapshot(*, force: bool = False) -> dict[str, Any]:
    global _KIWOOM_US_ACCOUNT_CACHE
    current = time.monotonic()
    with _KIWOOM_US_ACCOUNT_LOCK:
        if (
            not force
            and _KIWOOM_US_ACCOUNT_CACHE is not None
            and current - _KIWOOM_US_ACCOUNT_CACHE[0] < KIWOOM_ACCOUNT_CACHE_SECONDS
        ):
            return dict(_KIWOOM_US_ACCOUNT_CACHE[1])
        try:
            env_file = os.getenv("KIWOOM_US_MOCK_ENV_FILE", ".env.kiwoom.us.mock")
            config = KiwoomRestConfig.from_env(env_file)
            if config.mode != "mock":
                raise ValueError("Kiwoom US account balance requires mock mode")
            client = KiwoomRestClient(config)
            account_check = verify_expected_account(client)
            if not account_check["matches"]:
                payload = {
                    "connected": False,
                    "account_ready": False,
                    "account_mismatch": True,
                    "broker": "KIWOOM",
                    "environment": "mock",
                    "market": "US",
                    "currency": "USD",
                    "balance_source": "Kiwoom REST ka00001",
                    "time": now_kst(),
                    "expected_account": account_check["expected_masked"],
                    "actual_account": account_check["actual_masked"],
                    "error": (
                        f"HTS {account_check['expected_masked']} / "
                        f"REST {account_check['actual_masked']} 계좌 불일치"
                    ),
                    "positions": [],
                    "trades": [],
                }
                _KIWOOM_US_ACCOUNT_CACHE = (current, payload)
                return dict(payload)
            account = read_kiwoom_us_account(
                client,
                starting_equity=Decimal(str(config.starting_equity or 0)),
            )
            # ``ust21510`` is a day-scoped execution query.  Once the US
            # session rolls over it returns no rows, which used to make the
            # account fall back to its opening equity and silently lose the
            # previous day's realized P/L in the dashboard.  The executor
            # ledger is the durable source for filled mock orders, so merge
            # its cumulative realized result when it is available.
            ledger_realized = kiwoom_us_ledger_realized_pnl(os.getenv("DATABASE_URL", ""))
            account = reconcile_kiwoom_us_account_metrics(account, ledger_realized)
            positions = [
                {
                    key: float(value) if isinstance(value, Decimal) else value
                    for key, value in row.items()
                }
                for row in account["positions"]
            ]
            trades = [
                {
                    key: float(value) if isinstance(value, Decimal) else value
                    for key, value in row.items()
                }
                for row in account.get("trades") or []
            ]
            stable_trades, trades_session_date, trades_stale = stable_broker_trades(
                trades,
                _KIWOOM_US_ACCOUNT_CACHE[1] if _KIWOOM_US_ACCOUNT_CACHE else None,
                "US",
            )
            payload = {
                "connected": bool(account["ready"]),
                "account_ready": bool(account["ready"]),
                "broker": "KIWOOM",
                "environment": "mock",
                "market": "US",
                "currency": "USD",
                "balance_source": "Kiwoom REST ust21110/ust21070/ust21510",
                "time": now_kst(),
                "account_mismatch": False,
                "expected_account": account_check["expected_masked"],
                "actual_account": account_check["actual_masked"],
                "starting_equity": float(account["starting_equity"]),
                "cash": float(account["cash"]),
                "orderable_cash": float(account["cash"]),
                "deposit_balance": float(account.get("deposit_balance") or 0),
                "withdrawable_cash": float(account.get("withdrawable_cash") or 0),
                "ledger_cash": float(account.get("ledger_cash") or 0),
                "settlement_pending": float(account.get("settlement_pending") or 0),
                "settlement_pending_estimated": True,
                "equity": float(account["equity"]),
                "position_value": float(account["position_value"]),
                "purchase_value": float(account["purchase_value"]),
                "realized_pnl": float(account.get("realized_pnl") or 0),
                "unrealized_pnl": float(account["unrealized_pnl"]),
                "total_pnl": float(
                    account["total_pnl"]
                    if account.get("total_pnl") is not None
                    else account["unrealized_pnl"]
                ),
                "return_pct": float(account["return_pct"]),
                "broker_return_pct": float(account["return_pct"]),
                "positions": positions,
                "trades": stable_trades,
                "trades_session_date": trades_session_date,
                "message": account["message"],
            }
            if trades_stale:
                payload["trades_stale"] = True
        except Exception as exc:
            if _KIWOOM_US_ACCOUNT_CACHE and _KIWOOM_US_ACCOUNT_CACHE[1].get("connected"):
                payload = {**_KIWOOM_US_ACCOUNT_CACHE[1], "stale": True, "error": str(exc)[:300]}
            else:
                payload = {
                    "connected": False,
                    "account_ready": False,
                    "broker": "KIWOOM",
                    "environment": "mock",
                    "market": "US",
                    "currency": "USD",
                    "time": now_kst(),
                    "error": str(exc)[:300],
                    "positions": [],
                }
        _KIWOOM_US_ACCOUNT_CACHE = (current, payload)
        return dict(payload)


def attach_kiwoom_mock_balance(payload: dict[str, Any]) -> dict[str, Any]:
    account = payload.get("account") or {}
    market = str(account.get("market") or "").upper()
    if market not in {"KR", "US"}:
        return payload
    broker = kiwoom_mock_account_snapshot() if market == "KR" else kiwoom_us_mock_account_snapshot()
    payload["broker_account"] = broker
    if not broker.get("connected"):
        return payload
    account["cash"] = broker["cash"]
    account["balance_source"] = broker["balance_source"]
    snapshot = payload.get("snapshot") or {}
    snapshot.update(
        {
            "time": broker["time"],
            "cash": broker["cash"],
            "equity": broker["equity"],
            "position_value": broker["position_value"],
            "unrealized_pnl": broker["unrealized_pnl"],
            "open_positions": len(broker["positions"]),
        }
    )
    payload["account"] = account
    payload["snapshot"] = snapshot
    return payload


def enrich_kiwoom_broker_trade_basis(
    broker: dict[str, Any],
    orders: list[dict[str, Any]],
) -> None:
    """Fill missing sell entry prices from broker inventory/order history.

    ``ust21510`` can return a sell fill without the earlier buy fill (for
    example when the buy was outside the returned execution window).  The
    account balance still exposes the weighted average for any remaining
    quantity, while the order ledger provides a fallback for fully closed
    lots.  Use those sources so the trade table never shows a blank buy price.
    """
    trades = broker.get("trades") or []
    if not trades:
        return
    orders_by_number = {
        str(order.get("order_no") or "").lstrip("0") or "0": order
        for order in orders
        if str(order.get("order_no") or "").strip()
    }
    # The broker's execution-history window can contain a SELL without its
    # original BUY.  When that happens, the linked paper trade still carries
    # the exact entry basis used when the sell was submitted.  Prefer that
    # order-number-matched basis over a remaining-position average.
    for trade in trades:
        if str(trade.get("side") or "").upper() != "SELL":
            continue
        if trade.get("entry_price") not in (None, "", 0):
            continue
        normalized_order = str(trade.get("order_no") or "").lstrip("0") or "0"
        order = orders_by_number.get(normalized_order) or {}
        entry_price = float(order.get("entry_price") or 0)
        quantity = float(trade.get("qty") or 0)
        exit_price = float(trade.get("price") or order.get("exit_price") or 0)
        if entry_price <= 0 or quantity <= 0 or exit_price <= 0:
            continue
        cost_basis = entry_price * quantity
        realized_value = order.get("realized_pnl")
        realized_pnl = (
            float(realized_value)
            if realized_value is not None
            else quantity * exit_price
            - cost_basis
            - float(trade.get("commission") or 0)
            - float(trade.get("tax") or 0)
        )
        trade["entry_price"] = entry_price
        trade["exit_price"] = exit_price
        trade["cost_basis"] = cost_basis
        trade["realized_pnl"] = realized_pnl
        trade["return_pct"] = realized_pnl / cost_basis * 100 if cost_basis else None
    def basis_symbol(value: Any) -> str:
        """Match Korean bare broker codes with the UI's .KS/.KQ symbols."""
        normalized = str(value or "").strip().upper()
        if normalized.endswith((".KS", ".KQ")):
            normalized = normalized[:-3]
        if re.fullmatch(r"A[0-9][0-9A-Z]{5}", normalized):
            normalized = normalized[1:]
        return normalized

    current_avg = {
        basis_symbol(position.get("symbol")): float(position.get("avg_price") or 0)
        for position in broker.get("positions") or []
        if position.get("symbol")
    }
    known_orders = {
        str(trade.get("order_no") or "").lstrip("0") or "0"
        for trade in trades
        if trade.get("order_no")
    }
    events: list[dict[str, Any]] = list(trades)
    for order in orders:
        status = str(order.get("status") or "").upper()
        order_no = str(order.get("order_no") or "").strip()
        if status not in {"FILLED", "PARTIAL", "PARTIALLY_FILLED"} or not order_no:
            continue
        normalized_order = order_no.lstrip("0") or "0"
        if normalized_order in known_orders:
            continue
        side = str(order.get("side") or "").upper()
        if side not in {"BUY", "SELL"}:
            continue
        # PARTIAL ledger rows store the requested quantity.  Using it as the
        # fill would erase too much inventory, so prefer the broker-confirmed
        # execution quantity and only fall back for a fully filled order.
        quantity = float(order.get("filled_quantity") or 0)
        if quantity <= 0 and status == "FILLED":
            quantity = float(order.get("quantity") or 0)
        price = float(order.get("fill_price") or order.get("reference_price") or 0)
        symbol = str(order.get("symbol") or "").strip().upper()
        if quantity <= 0 or price <= 0 or not symbol:
            continue
        events.append(
            {
                "order_no": order_no,
                "time": order.get("created_at") or order.get("updated_at") or "",
                "side": side,
                "symbol": symbol,
                "qty": quantity,
                "price": price,
                "commission": float(order.get("commission") or 0),
                "tax": float(order.get("tax") or 0),
                "_synthetic": True,
            }
        )

    inventory: dict[str, dict[str, float]] = {}
    chronological = sorted(
        events,
        key=lambda row: (
            str(row.get("time") or ""),
            0 if str(row.get("side") or "").upper() == "BUY" else 1,
            str(row.get("order_no") or ""),
        ),
    )
    for event in chronological:
        symbol = basis_symbol(event.get("symbol"))
        side = str(event.get("side") or "").upper()
        quantity = float(event.get("qty") or 0)
        price = float(event.get("price") or 0)
        if not symbol or quantity <= 0 or price <= 0:
            continue
        position = inventory.setdefault(symbol, {"quantity": 0.0, "cost": 0.0})
        if side == "BUY":
            position["quantity"] += quantity
            position["cost"] += quantity * price
            continue
        if side != "SELL":
            continue
        average_entry = (
            position["cost"] / position["quantity"]
            if position["quantity"] > 0 and position["cost"] > 0
            else 0.0
        ) or current_avg.get(symbol, 0.0)
        if average_entry <= 0:
            continue
        if event.get("entry_price") in (None, "", 0):
            cost_basis = average_entry * quantity
            exit_cost = float(event.get("commission") or 0) + float(event.get("tax") or 0)
            event["entry_price"] = average_entry
            event["cost_basis"] = cost_basis
            event["realized_pnl"] = quantity * price - cost_basis - exit_cost
            event["return_pct"] = event["realized_pnl"] / cost_basis * 100 if cost_basis else None
        matched_quantity = min(position["quantity"], quantity)
        position["quantity"] = max(0.0, position["quantity"] - matched_quantity)
        position["cost"] = max(0.0, position["cost"] - average_entry * matched_quantity)

    # Synthetic events are only used as reconstruction inputs; keep the API
    # payload's visible trade list limited to broker-reported executions.
    for trade in trades:
        # Entry/realized basis is only meaningful for an exit.  Applying the
        # remaining position average to BUY rows turns an ordinary purchase
        # into a fictitious realized gain/loss in strategy totals.
        if str(trade.get("side") or "").upper() != "SELL":
            continue
        if trade.get("entry_price") in (None, "", 0):
            symbol = basis_symbol(trade.get("symbol"))
            fallback = current_avg.get(symbol, 0.0)
            if fallback > 0:
                quantity = float(trade.get("qty") or 0)
                price = float(trade.get("price") or 0)
                if quantity > 0 and price > 0:
                    cost_basis = fallback * quantity
                    trade["entry_price"] = fallback
                    trade["cost_basis"] = cost_basis
                    trade["realized_pnl"] = quantity * price - cost_basis - float(trade.get("commission") or 0) - float(trade.get("tax") or 0)
                    trade["return_pct"] = trade["realized_pnl"] / cost_basis * 100 if cost_basis else None


def merge_broker_ledger_trades(
    broker: dict[str, Any],
    broker_orders: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Fill temporary gaps in Kiwoom execution history from our ledger.

    ``ust21510`` may lag or return no rows while the order executor has
    already recorded a confirmed FILLED/PARTIAL response.  The ledger row is
    still an execution fact; use its reference price only as a fallback until
    Kiwoom supplies the precise fill price.
    """
    trades = list(broker.get("trades") or [])
    known_order_numbers = {
        str(trade.get("order_no") or "").lstrip("0") or "0"
        for trade in trades
        if trade.get("order_no")
    }
    for order in broker_orders:
        status = str(order.get("status") or "").upper()
        order_no = str(order.get("order_no") or "").strip()
        attempt_numbers = {
            str(value).lstrip("0") or "0"
            for value in (order.get("order_numbers") or [order_no])
            if value
        }
        normalized_order = order_no.lstrip("0") or "0"
        if (
            status not in {"FILLED", "PARTIAL", "PARTIALLY_FILLED"}
            or not order_no
            or bool(attempt_numbers & known_order_numbers)
        ):
            continue
        quantity = float(order.get("filled_quantity") or order.get("quantity") or 0)
        price = float(order.get("fill_price") or order.get("reference_price") or 0)
        if quantity <= 0 or price <= 0:
            continue
        side = str(order.get("side") or "").upper()
        trades.append(
            {
                "account_id": "kiwoom-us-mock-broker",
                "broker_trade": True,
                "order_no": order_no,
                "time": order.get("updated_at") or order.get("created_at"),
                "side": side,
                "symbol": str(order.get("symbol") or "").upper(),
                "name": str(order.get("symbol") or "").upper(),
                "qty": quantity,
                "price": price,
                "notional": quantity * price,
                "realized_pnl": order.get("realized_pnl"),
                "entry_price": order.get("entry_price") if side == "SELL" else None,
                "exit_price": order.get("exit_price") or (price if side == "SELL" else None),
                "reason": f"키움 해외 모의계좌 체결 · 주문 {order_no}",
                "commission": 0.0,
                "tax": 0.0,
            }
        )
        known_order_numbers.update(attempt_numbers or {normalized_order})
    broker["trades"] = trades
    return trades


def attach_broker_strategy_allocations(payload: dict[str, Any]) -> dict[str, Any]:
    """Add broker-filled holdings already allocated to each strategy account."""
    broker = payload.get("broker_account") or {}
    accounts = payload.get("accounts") or []
    if not broker.get("connected") or not accounts:
        payload["broker_strategy_positions"] = {}
        payload["broker_strategy_metrics"] = {}
        return payload
    market = str((payload.get("account") or {}).get("market") or "").upper()
    # Domestic transaction history must be broker authoritative.  ka10076
    # already reports actual fills, while the internal ledger only stores the
    # signal/reference price.  Appending old FILLED/PARTIAL ledger rows here
    # produced duplicate historical trades, labelled them as overseas fills,
    # and displayed a non-execution price.  Keep the US lag fallback only;
    # never synthesize a visible Korean execution.
    if market != "KR":
        merge_broker_ledger_trades(broker, payload.get("broker_orders") or [])
    payload["broker_account"] = broker
    starting = {
        str(account.get("account_id")): float(account.get("starting_cash") or 0)
        for account in accounts
        if account.get("account_id")
    }
    enrich_kiwoom_broker_trade_basis(broker, payload.get("broker_orders") or [])
    allocations = kiwoom_broker_strategy_allocations(
        broker,
        payload.get("broker_orders") or [],
        starting,
    )
    # Kiwoom may return the ticker itself in ``frgn_stk_nm``.  Keep the
    # broker position authoritative for prices/quantity, but fill that
    # placeholder with the cached S&P 500 and ETF display names for the UI.
    symbol_names = {
        str(row.get("symbol") or "").upper(): str(row.get("name") or "").strip()
        for row in read_sp500_cache()
        if row.get("symbol") and row.get("name")
    }
    symbol_names.update(
        {
            str(symbol).upper(): str(details.get("name") or "").strip()
            for symbol, details in US_SINGLE_STOCK_ETF_DETAILS.items()
            if details.get("name")
        }
    )
    symbol_names.update(
        {
            "QQQ": "Invesco QQQ Trust",
            "TQQQ": "ProShares UltraPro QQQ",
            "SQQQ": "ProShares UltraPro Short QQQ",
            "SOXL": "Direxion Daily Semiconductor Bull 3X ETF",
            "SOXS": "Direxion Daily Semiconductor Bear 3X ETF",
            "SNDQ": "Tradr 2X Short SNDK Daily ETF",
            "AGPU": "Axe Compute",
            "STIM": "Neuronetics",
        }
    )
    for position in broker.get("positions") or []:
        symbol = str(position.get("symbol") or "").strip().upper()
        supplied = str(position.get("name") or "").strip()
        if symbol and (not supplied or supplied.upper() == symbol):
            position["name"] = symbol_names.get(symbol) or supplied or symbol
    for trade in broker.get("trades") or []:
        symbol = str(trade.get("symbol") or "").strip().upper()
        supplied = str(trade.get("name") or "").strip()
        if symbol and (not supplied or supplied.upper() == symbol):
            trade["name"] = symbol_names.get(symbol) or supplied or symbol
    strategy_positions: dict[str, list[dict[str, Any]]] = {}
    strategy_metrics: dict[str, dict[str, Any]] = {}
    for account_id, view in allocations.items():
        strategy_positions[account_id] = [
            {
                "account_id": account_id,
                "broker_position": True,
                "symbol": str(position.get("symbol") or ""),
                "name": (
                    str(position.get("name") or "").strip()
                    if str(position.get("name") or "").strip().upper()
                    not in {str(position.get("symbol") or "").strip().upper(), ""}
                    else symbol_names.get(str(position.get("symbol") or "").upper())
                    or str(position.get("symbol") or "")
                ),
                "qty": float(position.get("quantity") or 0),
                "avg_entry": float(position.get("avg_price") or 0),
                "current_price": float(position.get("current_price") or 0),
                "market_value": float(position.get("market_value") or 0),
                "position_pnl": float(position.get("unrealized_pnl") or 0),
                "return_pct": float(position.get("return_pct") or 0),
                "opened_at": None,
            }
            for position in view.get("positions") or []
        ]
        strategy_metrics[account_id] = {
            key: float(view.get(key) or 0)
            for key in ("starting_equity", "cash", "equity", "position_value", "realized_pnl", "unrealized_pnl", "total_pnl", "return_pct")
        }
    payload["broker_strategy_positions"] = strategy_positions
    payload["broker_strategy_metrics"] = strategy_metrics
    return payload


def portal_payload(state: DashboardState, user: dict[str, Any]) -> dict[str, Any]:
    user_count = 0
    active_user_count = 0
    account_count = 0
    conn = auth_conn(state)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE active = true) FROM app_users")
            counts = cur.fetchone()
            user_count = int(counts[0] or 0)
            active_user_count = int(counts[1] or 0)
            cur.execute("SELECT COUNT(*) FROM paper_accounts")
            account_count = int(cur.fetchone()[0] or 0)
        finally:
            cur.close()
    finally:
        conn.close()

    active_ids = set(active_paper_account_ids(state.database_url))
    account_ids = [account_id for account_id in visible_account_ids(user) if account_id in active_ids]
    # Load each market separately.  A combined paper payload has only one
    # ``account.market`` value, so attaching it to all strategies can pair a
    # domestic broker balance with US strategies (or vice versa).
    paper_payloads = []
    for market in ("US", "KR"):
        market_ids = account_ids_for_market(state.database_url, account_ids, market)
        if market_ids:
            paper_payloads.append(paper_status(state, market_ids))
    accounts = [account for payload in paper_payloads for account in (payload.get("accounts") or [])]
    positions = [position for payload in paper_payloads for position in (payload.get("positions") or [])]
    broker_strategy_metrics = {
        account_id: metrics
        for payload in paper_payloads
        for account_id, metrics in (payload.get("broker_strategy_metrics") or {}).items()
    }
    broker_strategy_positions = {
        account_id: rows
        for payload in paper_payloads
        for account_id, rows in (payload.get("broker_strategy_positions") or {}).items()
    }
    broker_connected = any(
        bool((payload.get("broker_account") or {}).get("connected"))
        for payload in paper_payloads
    )
    strategy_rows = []
    for account in accounts:
        account_id = str(account.get("account_id") or "")
        account_positions = [position for position in positions if position.get("account_id") == account_id]
        perf = account_performance(account, account_positions)
        # Once the Kiwoom mock broker is connected, the visible strategy
        # cards must use the broker-backed allocation.  The local paper
        # ledgers are still useful for diagnostics, but they can lag fills
        # and therefore must not be presented as the account return.
        broker_perf = broker_strategy_metrics.get(account_id)
        if broker_connected and broker_perf:
            perf = {
                "starting_cash": float(broker_perf.get("starting_equity") or account.get("starting_cash") or 0),
                "cash": float(broker_perf.get("cash") or 0),
                "position_value": float(broker_perf.get("position_value") or 0),
                "unrealized_pnl": float(broker_perf.get("unrealized_pnl") or 0),
                "equity": float(broker_perf.get("equity") or 0),
                "pnl": float(broker_perf.get("total_pnl") or 0),
                "return_pct": float(broker_perf.get("return_pct") or 0),
                "open_positions": len(broker_strategy_positions.get(account_id) or []),
            }
        strategy_rows.append(
            {
                "account_id": account_id,
                "name": strategy_display_name(account_id),
                "description": strategy_description(account_id),
                "market": account.get("market", "US"),
                "currency": account.get("currency", "USD"),
                **perf,
            }
        )
    total_start = sum(float(row.get("starting_cash") or 0) for row in accounts)
    total_equity = sum(float(row.get("equity") or 0) for row in strategy_rows)
    total_pnl = sum(float(row.get("pnl") or 0) for row in strategy_rows)
    market_totals = []
    broker_accounts: dict[str, dict[str, Any]] = {}
    for market in ("US", "KR"):
        rows = [row for row in strategy_rows if row.get("market") == market]
        if not rows:
            continue
        starting = sum(float(row.get("starting_cash") or 0) for row in rows)
        equity = sum(float(row.get("equity") or 0) for row in rows)
        trading_pnl = sum(float(row.get("pnl") or 0) for row in rows)
        market_total = {
                "market": market,
                "currency": rows[0].get("currency", "USD"),
                "starting_cash": starting,
                "equity": equity,
                "pnl": trading_pnl,
                "return_pct": (trading_pnl / starting * 100) if starting else 0,
            }
        if market in {"US", "KR"}:
            broker = (
                kiwoom_mock_account_snapshot()
                if market == "KR"
                else kiwoom_us_mock_account_snapshot()
            )
            broker_accounts[market] = broker
            if broker.get("connected"):
                market_total["equity"] = broker["equity"]
                market_total["pnl"] = float(
                    broker.get("total_pnl", broker["equity"] - starting)
                )
                market_total["return_pct"] = float(
                    broker.get("return_pct")
                    if broker.get("return_pct") is not None
                    else (market_total["pnl"] / starting * 100 if starting else 0)
                )
                market_total["balance_source"] = broker["balance_source"]
        market_totals.append(market_total)
    return {
        "time": now_kst(),
        "user": user,
        "counts": {
            "users": user_count,
            "active_users": active_user_count,
            "accounts": len(account_ids),
            "strategies": len(strategy_rows),
        },
        "total": {
            "starting_cash": total_start,
            "equity": total_equity,
            "pnl": total_pnl,
            "return_pct": (total_pnl / total_start * 100) if total_start else 0,
        },
        "strategies": strategy_rows,
        "accounts": accounts,
        "market_totals": market_totals,
        "broker_accounts": broker_accounts,
    }


def account_performance(account: dict[str, Any], positions: list[dict[str, Any]]) -> dict[str, Any]:
    start = float(account.get("starting_cash") or 0)
    cash = float(account.get("cash") or 0)
    position_value = sum(float(position.get("current_price") or position.get("avg_entry") or 0) * float(position.get("qty") or 0) for position in positions)
    unrealized = sum(float(position.get("position_pnl") or 0) for position in positions)
    equity = cash + position_value
    realized = float(account.get("realized_pnl") or 0)
    pnl = realized + unrealized
    return {
        "starting_cash": start,
        "cash": cash,
        "position_value": position_value,
        "unrealized_pnl": unrealized,
        "equity": equity,
        "pnl": pnl,
        "return_pct": (pnl / start * 100) if start else 0,
        "open_positions": len(positions),
    }


def system_status_payload(state: DashboardState | None = None) -> dict[str, Any]:
    if os.getenv("LIDY_DEPLOYMENT_MODE", "").lower() == "container" and state is not None and state.database_url:
        services = container_system_services(state.database_url)
        services.append(market_intelligence_runtime_status())
        return {
            "ok": all(system_service_healthy(service) for service in services),
            "time": now_kst(),
            "services": services,
        }

    service_specs = list(SYSTEM_SERVICES)
    if os.getenv("KIS_US_WS_ENABLED", "false").lower() == "true":
        service_specs.append(("us_kis_ws", "KIS 미국 WebSocket", "com.lidy.trader.us-kis-ws"))
    if os.getenv("KIWOOM_US_BRIDGE_ENABLED", "false").lower() == "true":
        service_specs.append(("us_kiwoom_ws", "키움 미국 실시간 시세", "com.lidy.trader.us-kiwoom-ws"))
    services = [launchd_service_status(key, name, label) for key, name, label in service_specs]
    if state is not None and state.database_url:
        for service in services:
            if service["key"] == "us_kis_ws":
                websocket_runtime = kis_us_websocket_runtime_status(service["running"])
                if websocket_runtime is not None:
                    service.update(websocket_runtime)
            elif service["key"] == "us_kiwoom_ws":
                service.update(kiwoom_us_bridge_runtime_status(service["running"]))
            elif service["key"] == "us_paper":
                service.update(paper_engine_runtime(state.database_url, "US", service["running"]))
            elif service["key"] == "us_kiwoom_mock":
                service.update(kiwoom_us_mock_executor_runtime_status(service["running"]))
            elif service["key"] == "kr_collector":
                service.update(kiwoom_bridge_runtime_status(service["running"]))
            elif service["key"] == "kr_paper":
                service.update(paper_engine_runtime(state.database_url, "KR", service["running"]))
            elif service["key"] == "kr_kiwoom_mock":
                service.update(kiwoom_mock_executor_runtime_status(service["running"]))
        services.append(market_intelligence_runtime_status())
    return {
        "ok": all(system_service_healthy(service) for service in services),
        "time": now_kst(),
        "services": services,
    }


def system_service_healthy(service: dict[str, Any]) -> bool:
    return bool(service.get("running")) and service.get("engine_state") not in {
        "stopped",
        "error",
        "waiting_credentials",
        "waiting_account",
        "configuration_error",
        "disabled",
    }


def kis_us_websocket_status() -> dict[str, Any]:
    status_path = Path(os.getenv("KIS_US_WS_STATUS_FILE", "logs/kis-us-ws-status.json")).expanduser()
    if not status_path.is_file():
        return {
            "configured": False,
            "active": False,
            "state": "not_started",
            "detail": "KIS 미국 웹소켓 미기동",
            "status_file": str(status_path),
        }
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("status payload must be an object")
        updated = parse_market_datetime(payload.get("updated_at"))
        age_seconds = (
            max(0.0, (datetime.now(KST) - updated.astimezone(KST)).total_seconds())
            if updated is not None
            else None
        )
        state = str(payload.get("state") or "unknown")
        fresh = age_seconds is not None and age_seconds <= KIS_US_WS_STATUS_MAX_AGE_SECONDS
        active = fresh and state in {"connected", "streaming", "subscribing"}
        return {
            **payload,
            "configured": True,
            "active": active,
            "fresh": fresh,
            "age_seconds": round(age_seconds, 1) if age_seconds is not None else None,
            "status_file": str(status_path),
        }
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return {
            "configured": True,
            "active": False,
            "fresh": False,
            "state": "error",
            "detail": f"웹소켓 상태 파일 오류: {exc}",
            "status_file": str(status_path),
        }


def kis_us_websocket_runtime_status(process_running: bool) -> dict[str, Any] | None:
    payload = kis_us_websocket_status()
    if not payload.get("configured") or not payload.get("fresh"):
        return None
    state = str(payload.get("state") or "unknown")
    if not process_running:
        engine_state = "stopped"
    elif state in {"connected", "streaming"}:
        engine_state = "running"
    elif state in {"starting", "connecting", "subscribing", "reconnecting"}:
        engine_state = "warming_up"
    else:
        engine_state = "error"
    return {
        "engine_state": engine_state,
        "detail": str(payload.get("detail") or state),
        "last_update_at": payload.get("updated_at"),
        "last_tick_at": payload.get("last_tick_at"),
        "websocket_state": state,
        "websocket_symbols": payload.get("subscribed_symbols"),
    }


def kiwoom_bridge_status() -> dict[str, Any]:
    status_path = Path(
        os.getenv("KIWOOM_BRIDGE_STATUS_FILE", "logs/kr-kiwoom-ws-status.json")
    ).expanduser()
    if not status_path.is_file():
        return {
            "configured": False,
            "fresh": False,
            "state": "not_started",
            "detail": "웹소켓 상태 없음",
            "status_file": str(status_path),
        }
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("status payload must be an object")
        updated = parse_market_datetime(payload.get("updated_at"))
        current = datetime.now(KST)
        age_seconds = (
            max(0.0, (current - updated.astimezone(KST)).total_seconds())
            if updated is not None
            else None
        )
        last_tick = parse_market_datetime(payload.get("last_tick_at"))
        tick_age_seconds = (
            max(0.0, (current - last_tick.astimezone(KST)).total_seconds())
            if last_tick is not None
            else None
        )
        return {
            **payload,
            "configured": True,
            "fresh": age_seconds is not None and age_seconds <= KIWOOM_BRIDGE_STATUS_MAX_AGE_SECONDS,
            "age_seconds": round(age_seconds, 1) if age_seconds is not None else None,
            "tick_age_seconds": round(tick_age_seconds, 1) if tick_age_seconds is not None else None,
            "status_file": str(status_path),
        }
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return {
            "configured": True,
            "fresh": False,
            "state": "error",
            "detail": f"웹소켓 상태 파일 오류: {exc}",
            "status_file": str(status_path),
        }


def kiwoom_us_bridge_status() -> dict[str, Any]:
    status_path = Path(
        os.getenv("KIWOOM_US_BRIDGE_STATUS_FILE", "logs/us-kiwoom-ws-status.json")
    ).expanduser()
    if not status_path.is_file():
        return {
            "configured": False,
            "fresh": False,
            "state": "not_started",
            "detail": "미국 웹소켓 상태 없음",
            "status_file": str(status_path),
        }
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("status payload must be an object")
        updated = parse_market_datetime(payload.get("updated_at"))
        current = datetime.now(KST)
        age_seconds = (
            max(0.0, (current - updated.astimezone(KST)).total_seconds())
            if updated is not None
            else None
        )
        last_tick = parse_market_datetime(payload.get("last_tick_at"))
        tick_age_seconds = (
            max(0.0, (current - last_tick.astimezone(KST)).total_seconds())
            if last_tick is not None
            else None
        )
        return {
            **payload,
            "configured": True,
            "fresh": age_seconds is not None and age_seconds <= KIWOOM_BRIDGE_STATUS_MAX_AGE_SECONDS,
            "age_seconds": round(age_seconds, 1) if age_seconds is not None else None,
            "tick_age_seconds": round(tick_age_seconds, 1) if tick_age_seconds is not None else None,
            "status_file": str(status_path),
        }
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return {
            "configured": True,
            "fresh": False,
            "state": "error",
            "detail": f"미국 웹소켓 상태 파일 오류: {exc}",
            "status_file": str(status_path),
        }


def korean_market_open(reference: datetime | None = None) -> bool:
    current = (reference or datetime.now(KST)).astimezone(KST)
    minutes = current.hour * 60 + current.minute
    return current.weekday() < 5 and 9 * 60 <= minutes < 15 * 60 + 30


def us_market_data_active(reference: datetime | None = None) -> bool:
    current = (reference or datetime.now(KST)).astimezone(ET)
    minutes = current.hour * 60 + current.minute
    return current.weekday() < 5 and 4 * 60 <= minutes < 20 * 60


def _kiwoom_bridge_runtime_status(
    process_running: bool,
    payload: dict[str, Any],
    *,
    market_active: bool,
    tick_limit: float,
) -> dict[str, Any]:
    state = str(payload.get("state") or "unknown")
    websocket_ok = bool(
        payload.get("fresh")
        and state in {"connected", "streaming"}
        and payload.get("kiwoom_connected") is not False
    )
    tick_age = payload.get("tick_age_seconds")
    tick_live = tick_age is not None and float(tick_age) <= tick_limit
    queue_depth = int(payload.get("queue_depth") or 0)
    queue_capacity = max(1, int(payload.get("queue_capacity") or 100000))
    persisted_trades = int(payload.get("persisted_trades") or 0)
    receiver_dropped = int(payload.get("receiver_dropped_count") or 0)
    storage_ok = state not in {"storage_error", "backpressure"} and receiver_dropped == 0

    if not process_running:
        engine_state = "stopped"
        detail = "프로세스 중지"
    elif not payload.get("configured"):
        engine_state = "warming_up"
        detail = "프로세스 정상 · 웹소켓 상태 확인 중"
    elif not websocket_ok:
        engine_state = "error"
        detail = f"프로세스 정상 · 웹소켓 {state} · 실시간 틱 중단"
    elif not storage_ok:
        engine_state = "error"
        detail = f"프로세스 정상 · 웹소켓 연결 · Mac 저장 드롭 {receiver_dropped:,}건"
    elif market_active and not tick_live:
        engine_state = "error"
        age_label = "수신 전" if tick_age is None else f"{int(float(tick_age))}초 전"
        detail = f"프로세스 정상 · 웹소켓 연결 · 틱 지연 {age_label}"
    elif not market_active:
        engine_state = "market_closed"
        detail = f"프로세스 정상 · 웹소켓 연결 · {int(payload.get('subscribed_symbols') or 0)}종목 장외 대기"
    else:
        engine_state = "running"
        detail = (
            f"프로세스 정상 · 웹소켓 연결 · 실시간 틱 {int(float(tick_age or 0))}초 전"
            f" · 저장 큐 {queue_depth:,}건"
        )

    process_stage = "ok" if process_running else "error"
    websocket_stage = "ok" if websocket_ok else "error" if process_running else "waiting"
    tick_stage = (
        "ok" if tick_live else "waiting" if websocket_ok and not market_active else "error"
    )
    storage_stage = (
        "error"
        if not storage_ok or queue_depth >= queue_capacity
        else "waiting"
        if queue_depth >= queue_capacity * 0.8
        else "ok"
    )
    return {
        "engine_state": engine_state,
        "detail": detail,
        "last_update_at": payload.get("updated_at"),
        "last_tick_at": payload.get("last_tick_at"),
        "websocket_state": state,
        "websocket_symbols": int(payload.get("subscribed_symbols") or 0),
        "received_trades": int(payload.get("received_trades") or 0),
        "persisted_trades": persisted_trades,
        "queue_depth": queue_depth,
        "queue_capacity": queue_capacity,
        "max_queue_depth": int(payload.get("max_queue_depth") or 0),
        "batch_errors": int(payload.get("batch_errors") or 0),
        "receiver_dropped_count": receiver_dropped,
        "sequence_gaps": int(payload.get("sequence_gaps") or 0),
        "dropped_count": int(payload.get("dropped_count") or 0),
        "status_stages": [
            {"label": "프로세스", "state": process_stage, "value": "정상" if process_running else "중지"},
            {"label": "웹소켓", "state": websocket_stage, "value": "연결" if websocket_ok else state},
            {
                "label": "실시간 틱",
                "state": tick_stage,
                "value": f"{int(float(tick_age))}초 전" if tick_age is not None else "대기",
            },
            {
                "label": "DB 저장",
                "state": storage_stage,
                "value": (
                    f"큐 {queue_depth:,}/{queue_capacity:,} · 저장 {persisted_trades:,}"
                    if receiver_dropped == 0
                    else f"Mac 드롭 {receiver_dropped:,} · 큐 {queue_depth:,}"
                ),
            },
        ],
    }


def kiwoom_bridge_runtime_status(process_running: bool) -> dict[str, Any]:
    return _kiwoom_bridge_runtime_status(
        process_running,
        kiwoom_bridge_status(),
        market_active=korean_market_open(),
        tick_limit=float(os.getenv("PAPER_KR_POSITION_MAX_TICK_AGE_SECONDS", "10")),
    )


def kiwoom_us_bridge_runtime_status(process_running: bool) -> dict[str, Any]:
    return _kiwoom_bridge_runtime_status(
        process_running,
        kiwoom_us_bridge_status(),
        market_active=us_market_data_active(),
        tick_limit=float(os.getenv("KIWOOM_US_BRIDGE_MAX_TICK_AGE_SECONDS", "30")),
    )


def kiwoom_mock_executor_runtime_status(process_running: bool) -> dict[str, Any]:
    status_path = Path(
        os.getenv("KIWOOM_MOCK_STATUS_FILE", "logs/kiwoom-mock-executor-status.json")
    ).expanduser()
    if not process_running:
        return {
            "engine_state": "stopped",
            "detail": "주문 실행기 중지",
            "last_update_at": None,
        }
    if not status_path.is_file():
        return {
            "engine_state": "warming_up",
            "detail": "주문 실행기 시작 중",
            "last_update_at": None,
        }
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
        updated = parse_market_datetime(payload.get("updated_at"))
        age_seconds = (
            max(0.0, (datetime.now(KST) - updated.astimezone(KST)).total_seconds())
            if updated is not None
            else None
        )
        state = str(payload.get("state") or "warming_up")
        if age_seconds is None or age_seconds > 180:
            return {
                "engine_state": "stopped",
                "detail": "상태 갱신 중단",
                "last_update_at": payload.get("updated_at"),
            }
        return {
            "engine_state": state,
            "detail": str(payload.get("detail") or state),
            "last_update_at": payload.get("updated_at"),
        }
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return {
            "engine_state": "error",
            "detail": f"상태 파일 오류: {exc}",
            "last_update_at": None,
        }


def kiwoom_us_mock_executor_runtime_status(process_running: bool) -> dict[str, Any]:
    status_path = Path(
        os.getenv("KIWOOM_US_MOCK_STATUS_FILE", "logs/kiwoom-us-mock-executor-status.json")
    ).expanduser()
    if not process_running:
        return {"engine_state": "stopped", "detail": "미국 주문 실행기 중지", "last_update_at": None}
    if not status_path.is_file():
        return {"engine_state": "warming_up", "detail": "미국 주문 실행기 시작 중", "last_update_at": None}
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
        updated = parse_market_datetime(payload.get("updated_at"))
        age_seconds = (
            max(0.0, (datetime.now(KST) - updated.astimezone(KST)).total_seconds())
            if updated is not None
            else None
        )
        state = str(payload.get("state") or "warming_up")
        if age_seconds is None or age_seconds > 180:
            return {
                "engine_state": "stopped",
                "detail": "미국 주문 상태 갱신 중단",
                "last_update_at": payload.get("updated_at"),
            }
        ledger_consistent = bool(payload.get("ledger_consistent"))
        detail = str(payload.get("detail") or state)
        if ledger_consistent:
            detail += " · 계좌·체결·원장 일치"
        return {
            "engine_state": state,
            "detail": detail,
            "last_update_at": payload.get("updated_at"),
            "broker_account_ready": bool(payload.get("broker_account_ready")),
            "ledger_consistent": ledger_consistent,
            "broker_open_orders": int(payload.get("broker_open_orders") or 0),
            "quantity_mismatches": payload.get("quantity_mismatches") or [],
        }
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return {"engine_state": "error", "detail": f"상태 파일 오류: {exc}", "last_update_at": None}


def market_intelligence_payload() -> dict[str, Any]:
    payload = read_market_intelligence()
    generated = parse_market_datetime(payload.get("generated_at"))
    age_seconds: float | None = None
    if generated is not None:
        age_seconds = max(0.0, (datetime.now(KST) - generated.astimezone(KST)).total_seconds())
    refresh_seconds = 300
    try:
        refresh_seconds = max(60, int(os.getenv("MARKET_INTELLIGENCE_REFRESH_SECONDS", "300")))
    except ValueError:
        pass
    source_rows = payload.get("sources") or []
    running_sources = sum(1 for row in source_rows if row.get("state") == "running")
    configured_sources = sum(1 for row in source_rows if row.get("state") != "not_configured")
    stale = age_seconds is None or age_seconds > refresh_seconds * 3
    payload.update(
        {
            "ok": running_sources > 0 and not stale,
            "stale": stale,
            "age_seconds": round(age_seconds, 1) if age_seconds is not None else None,
            "running_sources": running_sources,
            "configured_sources": configured_sources,
        }
    )
    return payload


def market_intelligence_runtime_status() -> dict[str, Any]:
    payload = market_intelligence_payload()
    strategy = payload.get("strategy") or {}
    sources = payload.get("sources") or []
    not_configured = [row.get("name") for row in sources if row.get("state") == "not_configured"]
    if payload["ok"]:
        detail = f"정상 · 소스 {payload['running_sources']}/{max(payload['configured_sources'], 1)} · {strategy.get('summary') or '전략 중립'}"
        if not_configured:
            detail += f" · {', '.join(str(item) for item in not_configured)} 키 미설정"
    elif payload.get("generated_at"):
        detail = f"수집 지연 · 마지막 갱신 {int(payload.get('age_seconds') or 0)}초 전"
    else:
        detail = "수집 준비 중 · 미국 전략 엔진에서 시작"
    warming_up = not payload.get("generated_at")
    return {
        "key": "market_intelligence",
        "name": "뉴스·장전 전략",
        "label": "lidy-trade-market-intelligence",
        "running": bool(payload["ok"] or warming_up),
        "state": "running" if payload["ok"] else "warming_up" if warming_up else "stale",
        "pid": None,
        "engine_state": "warming_up" if warming_up else "running" if payload["ok"] else "stopped",
        "detail": detail,
        "last_update_at": payload.get("generated_at"),
    }


def container_system_services(database_url: str) -> list[dict[str, Any]]:
    services = [
        {
            "key": "web",
            "name": "웹 서버",
            "label": "lidy-trade-web",
            "running": True,
            "state": "running",
            "pid": None,
            "detail": "컨테이너 정상 · 요청 처리 중",
        }
    ]
    services.append(collector_runtime_status(database_url, "US", "us_collector", "미국 시세 수집"))
    us_paper = paper_engine_runtime(database_url, "US", True)
    services.append(
        {
            "key": "us_paper",
            "name": "미국 전략 엔진",
            "label": "lidy-trade-us-paper",
            "running": us_paper["engine_state"] != "stopped",
            "state": "running" if us_paper["engine_state"] != "stopped" else "stopped",
            "pid": None,
            **us_paper,
        }
    )
    services.append(collector_runtime_status(database_url, "KR", "kr_collector", "국내 시세 수집"))
    kr_paper = paper_engine_runtime(database_url, "KR", True)
    services.append(
        {
            "key": "kr_paper",
            "name": "국내 전략 엔진",
            "label": "lidy-trade-kr-paper",
            "running": kr_paper["engine_state"] != "stopped",
            "state": "running" if kr_paper["engine_state"] != "stopped" else "stopped",
            "pid": None,
            **kr_paper,
        }
    )
    return services


def collector_runtime_status(database_url: str, market: str, key: str, name: str) -> dict[str, Any]:
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    cur = conn.cursor()
    try:
        if market == "KR":
            cur.execute("SELECT MAX(ts) FROM ticks WHERE symbol LIKE '%.KS' OR symbol LIKE '%.KQ'")
        else:
            cur.execute("SELECT MAX(ts) FROM ticks WHERE symbol NOT LIKE '%.KS' AND symbol NOT LIKE '%.KQ'")
        row = cur.fetchone()
    finally:
        cur.close()
        conn.close()
    latest = row[0] if row else None
    age_seconds: float | None = None
    if latest is not None:
        if latest.tzinfo is None:
            latest = latest.replace(tzinfo=KST)
        age_seconds = max(0.0, (datetime.now(KST) - latest.astimezone(KST)).total_seconds())
    timeout_seconds = COLLECTOR_RUNTIME_TIMEOUT_SECONDS if market == "KR" else US_COLLECTOR_RUNTIME_TIMEOUT_SECONDS
    running = age_seconds is not None and age_seconds <= timeout_seconds
    if running:
        detail = f"수집기 정상 · 마지막 저장 {int(age_seconds or 0)}초 전"
    elif latest is None:
        detail = "수집기 정지 · 저장된 시세 없음"
    else:
        detail = f"수집기 정지 의심 · 마지막 저장 {int(age_seconds or 0)}초 전"
    return {
        "key": key,
        "name": name,
        "label": f"lidy-trade-{key.replace('_', '-')}",
        "running": running,
        "state": "running" if running else "stopped",
        "pid": None,
        "detail": detail,
        "last_tick_at": latest.isoformat() if latest is not None else None,
        "runtime_age_seconds": round(age_seconds, 1) if age_seconds is not None else None,
    }


def recent_kiwoom_order_attempts(
    database_url: str,
    market: str,
    account_ids: list[str] | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Return broker-delivery state without mutating or recreating schemas."""
    normalized_market = market.upper()
    table = "kiwoom_mock_order_ledger" if normalized_market == "KR" else "kiwoom_us_mock_order_ledger"
    reconciliation_columns = (
        ",l.original_quantity,l.filled_quantity,l.remaining_quantity,l.order_numbers,l.order_fills"
        if normalized_market == "US"
        else ",NULL::numeric,NULL::numeric,NULL::numeric,NULL::jsonb,NULL::jsonb"
    )
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    cur = conn.cursor()
    try:
        cur.execute("SELECT to_regclass(%s)", (f"public.{table}",))
        if not cur.fetchone()[0]:
            return []
        conditions = []
        parameters: list[Any] = []
        if account_ids:
            conditions.append("l.account_id = ANY(%s)")
            parameters.append(account_ids)
        where_sql = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        # Keep enough of today's ledger to reconstruct the complete return
        # series.  The UI requests a bounded day-sized window, so this does
        # not become an unbounded table scan.
        parameters.append(max(1, min(limit, 5000)))
        cur.execute(
            f"""
            SELECT l.paper_trade_id,l.account_id,l.side,l.symbol,l.quantity,l.reference_price,
                   l.requested_notional,l.status,l.order_no,l.error,l.reason,l.created_at,l.updated_at,
                   l.response,t.strategy_snapshot,t.realized_pnl
                   {reconciliation_columns}
            FROM {table} l
            LEFT JOIN paper_trades t ON t.id = l.paper_trade_id
            {where_sql}
            ORDER BY l.updated_at DESC,l.id DESC
            LIMIT %s
            """,
            tuple(parameters),
        )
        rows = []
        for row in cur.fetchall():
            symbol = str(row[3] or "").upper()
            if normalized_market == "KR":
                symbol = kiwoom_domestic_symbol(symbol)
            response = row[13] if isinstance(row[13], dict) else {}
            if not response and isinstance(row[13], str):
                try:
                    parsed_response = json.loads(row[13])
                    response = parsed_response if isinstance(parsed_response, dict) else {}
                except (TypeError, ValueError):
                    response = {}
            execution = response.get("execution") if isinstance(response.get("execution"), dict) else {}
            strategy_snapshot = row[14] if isinstance(row[14], dict) else {}
            if not strategy_snapshot and isinstance(row[14], str):
                try:
                    parsed_snapshot = json.loads(row[14])
                    strategy_snapshot = parsed_snapshot if isinstance(parsed_snapshot, dict) else {}
                except (TypeError, ValueError):
                    strategy_snapshot = {}
            response_filled_quantity = next(
                (
                    kiwoom_number(execution.get(key))
                    for key in ("cntr_qty", "cnfm_qty", "tot_cntr_qty", "exec_qty", "filled_qty")
                    if execution.get(key) not in (None, "")
                ),
                0.0,
            )
            fill_price = next(
                (
                    kiwoom_number(execution.get(key))
                    for key in ("cntr_pric", "cntr_uv", "exec_pric", "fill_price", "ord_uv", "price")
                    if execution.get(key) not in (None, "")
                ),
                0.0,
            )
            rows.append(
                {
                    "paper_trade_id": int(row[0]),
                    "account_id": str(row[1]),
                    "side": str(row[2]).upper(),
                    "symbol": symbol,
                    "quantity": float(row[16] if row[16] is not None else row[4]),
                    "reference_price": float(row[5]),
                    "requested_notional": float(row[6]),
                    "status": str(row[7]).upper(),
                    "order_no": str(row[8] or ""),
                    "error": str(row[9] or ""),
                    "reason": str(row[10] or ""),
                    "created_at": row[11].isoformat(),
                    "updated_at": row[12].isoformat(),
                    "filled_quantity": (
                        float(row[17])
                        if row[17] is not None and float(row[17]) > 0
                        else response_filled_quantity or None
                    ),
                    "remaining_quantity": float(row[18]) if row[18] is not None else None,
                    "order_numbers": (
                        [str(value) for value in row[19] if value]
                        if isinstance(row[19], list)
                        else [str(row[8])] if row[8] else []
                    ),
                    "order_fills": (
                        {str(key): float(value) for key, value in row[20].items()}
                        if isinstance(row[20], dict)
                        else {}
                    ),
                    "fill_price": fill_price or None,
                    "commission": next(
                        (
                            kiwoom_number(execution.get(key))
                            for key in ("tdy_trde_cmsn", "trde_cmsn", "commission", "fee", "cmsn")
                            if execution.get(key) not in (None, "")
                        ),
                        0.0,
                    ),
                    "tax": next(
                        (
                            kiwoom_number(execution.get(key))
                            for key in ("tdy_trde_tax", "trde_tax", "tax")
                            if execution.get(key) not in (None, "")
                        ),
                        0.0,
                    ),
                    "entry_price": float(strategy_snapshot.get("entry_price") or 0) or None,
                    "exit_price": float(strategy_snapshot.get("exit_price") or 0) or None,
                    "realized_pnl": float(row[15]) if row[15] is not None else None,
                }
            )
        return rows
    finally:
        cur.close()
        conn.close()


def paper_engine_runtime(database_url: str, market: str, process_running: bool) -> dict[str, Any]:
    active_ids = set(active_paper_account_ids(database_url))
    strategies = [
        strategy
        for strategy in ALL_STRATEGIES
        if strategy.market == market and strategy.account_id in active_ids
    ]
    enabled_count = 0
    fresh_count = 0
    delayed_count = 0
    open_positions = 0
    max_points = 0
    latest_snapshot_at: str | None = None
    order_attempts = recent_kiwoom_order_attempts(
        database_url,
        market,
        [strategy.account_id for strategy in strategies],
    )
    latest_order_by_account: dict[str, dict[str, Any]] = {}
    for order in order_attempts:
        latest_order_by_account.setdefault(str(order["account_id"]), order)
    strategy_activities = []
    for strategy in strategies:
        store = PaperStore(database_url, strategy.account_id)
        try:
            payload = paper_status_payload(store)
        finally:
            store.close()
        account = paper_account_runtime(payload)
        if account.get("trading_enabled", True):
            enabled_count += 1
            if account.get("runtime_status") == "running":
                fresh_count += 1
            elif account.get("runtime_status") == "delayed":
                delayed_count += 1
        open_positions += len(payload.get("positions") or [])
        snapshot = payload.get("snapshot") or {}
        candidate = snapshot.get("top_candidate") or {}
        max_points = max(max_points, int(candidate.get("points") or 0))
        snapshot_at = snapshot.get("time")
        if snapshot_at and (latest_snapshot_at is None or str(snapshot_at) > latest_snapshot_at):
            latest_snapshot_at = str(snapshot_at)
        positions = payload.get("positions") or []
        trades = payload.get("trades") or []
        latest_order = latest_order_by_account.get(strategy.account_id)
        order_status = str((latest_order or {}).get("status") or "").upper()
        order_is_current = False
        if latest_order and latest_order.get("updated_at"):
            try:
                order_time = datetime.fromisoformat(str(latest_order["updated_at"]))
                if order_time.tzinfo is None:
                    order_time = order_time.replace(tzinfo=KST)
                order_is_current = (datetime.now(KST) - order_time.astimezone(KST)).total_seconds() <= 60
            except ValueError:
                pass
        if account.get("runtime_status") in {"stopped", "delayed", "off", "market_closed"}:
            activity_state = str(account.get("runtime_status"))
        elif order_is_current and order_status in {"REJECTED", "BLOCKED", "UNKNOWN", "PENDING"}:
            activity_state = f"order_{order_status.lower()}"
        elif positions:
            activity_state = "managing_position"
        else:
            activity_state = "evaluating_entry"
        strategy_activities.append(
            {
                "account_id": strategy.account_id,
                "name": strategy_display_name(strategy.account_id),
                "runtime_status": account.get("runtime_status"),
                "activity_state": activity_state,
                "last_evaluation_at": snapshot_at,
                "runtime_age_seconds": account.get("runtime_age_seconds"),
                "evaluation_interval_seconds": 1,
                "open_positions": len(positions),
                "position_symbols": [position.get("symbol") for position in positions],
                "candidate": {
                    "symbol": candidate.get("symbol"),
                    "signal": candidate.get("signal"),
                    "reason": candidate.get("reason"),
                    "points": int(candidate.get("points") or 0),
                    "score": candidate.get("score"),
                } if candidate else None,
                "last_trade": {
                    "time": trades[0].get("time"),
                    "side": trades[0].get("side"),
                    "symbol": trades[0].get("symbol"),
                    "reason": trades[0].get("reason"),
                } if trades else None,
                "broker_order": latest_order,
            }
        )

    snapshot_window_open = paper_snapshot_allowed(strategy=strategies[0] if strategies else None)
    if not process_running:
        engine_state = "stopped"
        detail = "엔진 정지 · 최신 응답 없음"
    elif enabled_count == 0:
        engine_state = "off"
        detail = "엔진 정상 · 전략 전체 OFF"
    elif not snapshot_window_open:
        engine_state = "market_closed"
        detail = "엔진 정상 · 장 시간 대기"
    elif fresh_count == 0 and delayed_count == 0:
        engine_state = "stopped"
        detail = "엔진 정지 · 최신 응답 없음"
    elif delayed_count:
        engine_state = "delayed"
        detail = f"엔진 정상 · 전략 응답 지연 {delayed_count}/{enabled_count}"
    elif open_positions:
        engine_state = "trading"
        detail = f"엔진 정상 · 포지션 {open_positions}개 운용 중"
    elif max_points < 25:
        engine_state = "warming_up"
        detail = f"엔진 정상 · 데이터 워밍업 {max_points}/25분"
    else:
        engine_state = "waiting_entry"
        detail = "엔진 정상 · 진입 조건 대기"
    return {
        "engine_state": engine_state,
        "detail": detail,
        "enabled_strategies": enabled_count,
        "fresh_strategies": fresh_count,
        "delayed_strategies": delayed_count,
        "open_positions": open_positions,
        "warmup_points": max_points,
        "last_snapshot_at": latest_snapshot_at,
        "strategy_activities": strategy_activities,
    }


def launchd_service_status(key: str, name: str, label: str) -> dict[str, Any]:
    target = f"gui/{os.getuid()}/{label}"
    try:
        result = subprocess.run(
            ["/bin/launchctl", "print", target],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return {"key": key, "name": name, "label": label, "running": False, "state": "unavailable", "detail": str(exc)}

    output = result.stdout if result.returncode == 0 else result.stderr
    state_match = re.search(r"^\s*state\s*=\s*([^\n]+)", output, re.MULTILINE)
    pid_match = re.search(r"^\s*pid\s*=\s*(\d+)", output, re.MULTILINE)
    state_value = state_match.group(1).strip() if state_match else "not loaded"
    running = result.returncode == 0 and state_value == "running"
    return {
        "key": key,
        "name": name,
        "label": label,
        "running": running,
        "state": state_value,
        "pid": int(pid_match.group(1)) if pid_match else None,
    }


def strategy_display_name(account_id: str) -> str:
    return {
        "paper-scalp": "scalp-fast",
        "paper-trend": "trend-protect",
        "paper-conservative": "conservative-one",
        "paper-breakout": "volume-breakout",
        "kr-paper-scalp": "scalp-fast",
        "kr-paper-trend": "trend-protect",
        "kr-paper-conservative": "conservative-one",
        "kr-paper-breakout": "volume-breakout",
    }.get(account_id, account_id or "paper")


def strategy_description(account_id: str) -> str:
    return {
        "paper-scalp": "+0.8%에서 절반을 실현하고 상승 지속 시 목표 비중을 한 번 복원하는 단기 모멘텀 전략입니다.",
        "paper-trend": "일부 수익을 먼저 확정한 뒤 상승 지속 시 추가매수하고 촘촘한 트레일링으로 보호하는 전략입니다.",
        "paper-conservative": "엄격하게 진입하고 +0.8%에서 절반 실현 후 확인된 상승에만 한 번 추가매수하는 전략입니다.",
        "paper-breakout": "거래량 돌파 종목의 절반 수익을 먼저 확정하고 상승 지속분은 추가매수·트레일링합니다.",
        "kr-paper-scalp": "국내 상승률 상위 30종목을 빠르게 순환하는 단기 모멘텀 전략입니다.",
        "kr-paper-trend": "국내 상승 종목의 추세를 보호성 트레일링으로 운용하는 전략입니다.",
        "kr-paper-conservative": "국내 최상위 후보 한 종목에 집중하는 보수형 전략입니다.",
        "kr-paper-breakout": "국내 승률 1위 단일 전략입니다. 거래량 돌파와 5분 모멘텀을 확인하고, 종목별 미수 가능액 안에서 최대 2배로 운용합니다.",
    }.get(account_id, "모의투자 전략 계좌입니다.")


def status_payload(state: DashboardState) -> dict[str, Any]:
    config = state.config
    return {
        "time": now_kst(),
        "env_file": state.env_file,
        "env": config.env,
        "base_url": config.base_url,
        "account_no": mask(config.account_no),
        "account_product_code": config.account_product_code,
        "app_key": mask(config.app_key, keep=4),
        "app_secret": "set" if config.app_secret else "missing",
        "hts_id": mask(config.hts_id, keep=3),
        "token": state.client.token_status(),
        "database": database_status(state),
    }


def mask(value: str, keep: int = 2) -> str:
    if not value:
        return "missing"
    if len(value) <= keep * 2:
        return "*" * len(value)
    return value[:keep] + "*" * (len(value) - keep * 2) + value[-keep:]


def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST")


def database_status(state: DashboardState) -> dict[str, Any]:
    if not state.database_url:
        return {"configured": False, "ok": False}
    try:
        sink = PostgresSink(state.database_url)
        try:
            cur = sink.conn.cursor()
            try:
                cur.execute("SELECT ts FROM ticks ORDER BY ts DESC LIMIT 1")
                row = cur.fetchone()
            finally:
                cur.close()
            return {
                "configured": True,
                "ok": True,
                "latest_time": row[0].isoformat() if row else None,
            }
        finally:
            sink.close()
    except Exception as exc:
        return {"configured": True, "ok": False, "error": str(exc)}


def domestic_api_status(state: DashboardState) -> dict[str, Any]:
    limits = OrderLimits.from_env()
    latest = None
    if state.database_url:
        conn = auth_conn(state)
        try:
            cur = conn.cursor()
            try:
                cur.execute("SELECT ts,symbol,price FROM ticks WHERE exchange='KIS' ORDER BY ts DESC LIMIT 1")
                row = cur.fetchone()
                if row:
                    latest = {"time": row[0].isoformat(), "symbol": row[1], "price": float(row[2])}
            finally:
                cur.close()
        finally:
            conn.close()
    return {
        "time": now_kst(),
        "environment": state.config.env,
        "base_url": state.config.base_url,
        "websocket_url": state.config.websocket_url,
        "credentials_ready": bool(state.config.app_key and state.config.app_secret and state.config.account_no),
        "account": mask(state.config.account_no),
        "product_code": state.config.account_product_code,
        "live_trading_enabled": os.getenv("KIS_LIVE_TRADING_ENABLED", "false").lower() == "true",
        "limits": {
            "max_order_notional": float(limits.max_order_notional),
            "max_daily_notional": float(limits.max_daily_notional),
            "max_orders_per_day": limits.max_orders_per_day,
        },
        "latest_websocket_tick": latest,
        "trade_dates": kis_fill_trade_dates(state.database_url, "KR"),
    }


def domestic_order_ledger(
    database_url: str,
    limit: int = 100,
    trade_date: str | None = None,
) -> dict[str, Any]:
    if not database_url:
        raise ValueError("DATABASE_URL is not configured")
    # Opening the gateway elsewhere creates this table before live orders; a missing table means no orders yet.
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(user=parsed.username, password=parsed.password, host=parsed.hostname, port=parsed.port or 5432, database=parsed.path.lstrip("/"))
    cur = conn.cursor()
    try:
        params: list[Any] = []
        where = ""
        if trade_date:
            selected = normalize_trade_date(trade_date, "KR")
            start = datetime.combine(selected, datetime.min.time(), tzinfo=KST)
            end = start + timedelta(days=1)
            where = " WHERE created_at >= %s AND created_at < %s"
            params.extend([start.astimezone(timezone.utc), end.astimezone(timezone.utc)])
        params.append(max(1, min(limit, 500)))
        cur.execute(
            f"""
            SELECT id,idempotency_key,environment,strategy,side,symbol,quantity,requested_price,
                   requested_notional,status,kis_order_no,kis_organization_no,error,created_at,updated_at
            FROM kis_order_ledger{where} ORDER BY id DESC LIMIT %s
            """,
            tuple(params),
        )
        return {
            "trade_dates": kis_fill_trade_dates(database_url, "KR"),
            "orders": [
                {
                    "id": row[0], "idempotency_key": row[1], "environment": row[2], "strategy": row[3],
                    "side": row[4], "symbol": row[5], "quantity": float(row[6]), "price": float(row[7]),
                    "notional": float(row[8]), "status": row[9], "order_no": row[10],
                    "organization_no": row[11], "error": row[12], "created_at": row[13].isoformat(), "updated_at": row[14].isoformat(),
                }
                for row in cur.fetchall()
            ]
        }
    finally:
        cur.close()
        conn.close()


def live_strategy_ledger_payload(
    state: DashboardState,
    ledger: LiveStrategyLedger,
    *,
    market: str,
    fill_limit: int = 200,
) -> dict[str, Any]:
    payload = ledger.summary(
        environment=state.config.env,
        market=market,
        fill_limit=fill_limit,
    )
    latest_by_symbol: dict[str, dict[str, Any]] = {}
    try:
        sink = PostgresSink(state.database_url)
        try:
            latest_by_symbol = {
                str(row.get("symbol") or "").upper(): row
                for row in sink.latest_ticks()
            }
        finally:
            sink.close()
    except Exception:
        latest_by_symbol = {}

    strategy_map = {
        (row["strategy"], row["currency"]): row for row in payload["strategies"]
    }
    for row in payload["strategies"]:
        row["unrealized_pnl"] = 0.0
        row["unpriced_positions"] = 0
    for position in payload["positions"]:
        symbol = str(position["symbol"]).upper()
        tick = latest_by_symbol.get(symbol)
        if tick is None and market.upper() == "KR":
            tick = latest_by_symbol.get(f"{symbol}.KS") or latest_by_symbol.get(f"{symbol}.KQ")
        mark_price = float(tick["price"]) if tick and tick.get("price") is not None else None
        position["mark_price"] = mark_price
        position["market_value"] = (
            mark_price * position["quantity"] if mark_price is not None else None
        )
        position["unrealized_pnl"] = (
            position["market_value"] - position["cost_basis"]
            if position["market_value"] is not None
            else None
        )
        position["mark_time"] = tick.get("time") if tick else None
        key = (position["strategy"], position["currency"])
        summary = strategy_map.get(key)
        if summary is None:
            summary = {
                "strategy": position["strategy"],
                "currency": position["currency"],
                "realized_pnl": 0.0,
                "fees": 0.0,
                "taxes": 0.0,
                "bought": 0.0,
                "sold": 0.0,
                "fill_count": 0,
                "estimated_cost_fills": 0,
                "unrealized_pnl": 0.0,
                "unpriced_positions": 0,
            }
            payload["strategies"].append(summary)
            strategy_map[key] = summary
        if position["unrealized_pnl"] is None:
            summary["unpriced_positions"] += 1
        else:
            summary["unrealized_pnl"] += position["unrealized_pnl"]
    for row in payload["strategies"]:
        row["total_pnl"] = row["realized_pnl"] + row["unrealized_pnl"]
    payload["accounting"] = {
        "basis": "strategy fills, including recorded fee and tax",
        "broker_average_used": False,
        "unmatched_external_orders_are_excluded": True,
    }
    payload["reconciliation"] = state.reconcile_status
    return payload


def submit_overseas_order(state: DashboardState, body: dict[str, Any]) -> dict[str, Any]:
    execute = bool(body.get("execute", False))
    if execute and state.config.env == "live" and os.getenv("KIS_LIVE_TRADING_ENABLED", "false").lower() != "true":
        raise PermissionError("live orders are locked")
    key = str(body.get("idempotency_key") or "").strip()
    if not key:
        raise ValueError("idempotency_key is required")
    symbol, side = str(body.get("symbol") or "").upper(), str(body.get("side") or "buy").lower()
    strategy = str(body.get("strategy") or "").strip()
    exchange = str(body.get("exchange") or "NASD").upper()
    if not strategy or len(strategy) > 64:
        raise ValueError("strategy is required and must be at most 64 characters")
    if side not in {"buy", "sell"}:
        raise ValueError("side must be buy or sell")
    qty, price = int(body.get("quantity") or 0), Decimal(str(body.get("price") or "0"))
    notional = price * qty
    if qty <= 0 or price < 0:
        raise ValueError("positive quantity and non-negative price are required")
    if notional > Decimal(os.getenv("KIS_US_MAX_ORDER_NOTIONAL", "2000")):
        raise ValueError("order notional exceeds US limit")
    gateway = DomesticOrderGateway(state.database_url, state.client)
    gateway.close()
    if execute and side == "sell":
        ledger = LiveStrategyLedger(state.database_url)
        try:
            available = ledger.available_quantity(
                environment=state.config.env,
                market="US",
                strategy=strategy,
                symbol=symbol,
                exchange=exchange,
            )
        finally:
            ledger.close()
        if Decimal(qty) > available:
            raise ValueError(
                f"strategy inventory shortage: requested {qty}, available {available}"
            )
    conn = auth_conn(state); cur = conn.cursor()
    try:
        cur.execute("SELECT status,response FROM kis_order_ledger WHERE idempotency_key=%s", (key,))
        row = cur.fetchone()
        if row:
            return {"duplicate": True, "status": row[0], "response": row[1]}
        cur.execute(
            """INSERT INTO kis_order_ledger
            (idempotency_key,market,environment,strategy,side,symbol,quantity,requested_price,requested_notional,status,request,exchange,currency)
            VALUES (%s,'US',%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,'USD')""",
            (key, state.config.env, strategy, side, symbol, qty, price, notional, "PENDING" if execute else "DRY_RUN", json.dumps(body), exchange),
        )
    finally:
        cur.close(); conn.close()
    try:
        response = state.client.order(side, symbol, qty, str(price), exchange, str(body.get("order_type") or "00"), execute)
        status = "SUBMITTED" if execute else "DRY_RUN"
        output = response.get("output") or {}
        conn = auth_conn(state); cur = conn.cursor()
        try:
            cur.execute("UPDATE kis_order_ledger SET status=%s,response=%s::jsonb,kis_order_no=%s,kis_organization_no=%s,updated_at=now() WHERE idempotency_key=%s", (status, json.dumps(response, default=str), output.get("ODNO"), output.get("KRX_FWDG_ORD_ORGNO"), key))
        finally:
            cur.close(); conn.close()
        return {"duplicate": False, "status": status, "response": response}
    except Exception as exc:
        conn = auth_conn(state); cur = conn.cursor()
        try: cur.execute("UPDATE kis_order_ledger SET status='REJECTED',error=%s,updated_at=now() WHERE idempotency_key=%s", (str(exc), key))
        finally: cur.close(); conn.close()
        raise


def minute_chart_payload(
    state: DashboardState,
    symbol: str,
    exchange: str,
    interval: int,
    range_days: int,
) -> dict[str, Any]:
    if state.database_url:
        try:
            sink = PostgresSink(state.database_url)
            try:
                points = sink.bars(symbol, limit=480)
                if points:
                    return {
                        "symbol": symbol,
                        "exchange": points[-1]["exchange"],
                        "interval": interval,
                        "range_days": range_days,
                        "provider": "PostgreSQL realtime bars_1m",
                        "points": points,
                    }
            finally:
                sink.close()
        except Exception:
            pass
    return state.client.minute_chart(symbol, exchange, interval, range_days)


def realtime_latest_payload(state: DashboardState, symbols_value: str) -> dict[str, Any]:
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    symbols = [part.strip().upper().replace("-", ".") for part in symbols_value.split(",") if part.strip()]
    sink = PostgresSink(state.database_url)
    try:
        rows = enrich_korean_tick_names(sink.latest_ticks(symbols or None))
        return {"time": now_kst(), "provider": "PostgreSQL ticks", "ticks": rows}
    finally:
        sink.close()


def enrich_korean_tick_names(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    for row in rows:
        symbol = str(row.get("symbol") or "").upper()
        if not symbol.endswith((".KS", ".KQ")):
            continue
        name = str(row.get("name") or "").strip()
        if name:
            KOREA_SYMBOL_NAME_CACHE[symbol] = name
            continue
        name = KOREA_SYMBOL_NAME_CACHE.get(symbol, "")
        if not name:
            try:
                name = fetch_korea_symbol_name(symbol)
            except Exception:
                name = ""
            if name:
                KOREA_SYMBOL_NAME_CACHE[symbol] = name
        row["name"] = name or None
    return rows


def korean_raw_code(value: Any) -> str:
    normalized = str(value or "").strip().upper().replace("_AL", "").replace("_NX", "")
    if normalized.endswith((".KS", ".KQ")):
        normalized = normalized[:-3]
    if normalized.startswith("A") and len(normalized) == 7:
        normalized = normalized[1:]
    return normalized


def apply_korean_broker_symbol_names(
    broker: dict[str, Any],
    details_by_code: dict[str, dict[str, str]],
) -> dict[str, Any]:
    """Use one canonical Korean symbol/name across balance and fill rows.

    Kiwoom balance/execution payloads usually use a bare six-character code,
    while realtime ticks and paper trades use ``.KS``/``.KQ``.  Comparing the
    literal strings makes a known Korean name disappear intermittently when
    the UI switches between broker and strategy data.  Resolve both formats
    through the bare code and replace ticker-shaped names with the DB name.
    """
    for key in ("positions", "trades"):
        rows = broker.get(key) or []
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            original_symbol = str(row.get("symbol") or "").strip().upper()
            code = korean_raw_code(original_symbol)
            if not code:
                continue
            details = details_by_code.get(code) or {}
            canonical_symbol = str(details.get("symbol") or original_symbol or code).strip().upper()
            supplied_name = str(row.get("name") or "").strip()
            supplied_code = korean_raw_code(supplied_name)
            placeholder = not supplied_name or supplied_code == code
            resolved_name = str(details.get("name") or "").strip()
            row["symbol"] = canonical_symbol
            if placeholder and resolved_name:
                row["name"] = resolved_name
            elif supplied_name:
                row["name"] = supplied_name
                if canonical_symbol.endswith((".KS", ".KQ")):
                    KOREA_SYMBOL_NAME_CACHE[canonical_symbol] = supplied_name
    return broker


def enrich_korean_broker_payload(payload: dict[str, Any], database_url: str) -> dict[str, Any]:
    broker = payload.get("broker_account") or {}
    rows = list(broker.get("positions") or []) + list(broker.get("trades") or [])
    codes = {korean_raw_code(row.get("symbol")) for row in rows if isinstance(row, dict)}
    codes.discard("")
    if not codes:
        return payload

    details_by_code: dict[str, dict[str, str]] = {}
    for target in KOREA_FIXED_TARGETS:
        code = korean_raw_code(target.get("code") or target.get("symbol"))
        if code in codes:
            details_by_code[code] = {
                "symbol": str(target.get("symbol") or code).upper(),
                "name": str(target.get("name") or "").strip(),
            }
    for symbol, name in KOREA_SYMBOL_NAME_CACHE.items():
        code = korean_raw_code(symbol)
        if code in codes and name:
            details_by_code[code] = {"symbol": symbol, "name": name}

    candidate_symbols = sorted(
        {symbol for code in codes for symbol in (f"{code}.KS", f"{code}.KQ")}
    )
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    cur = conn.cursor()
    try:
        cur.execute(
            """SELECT DISTINCT ON (symbol) symbol,name
               FROM ticks
               WHERE symbol = ANY(%s) AND COALESCE(name,'') <> ''
               ORDER BY symbol,ts DESC""",
            (candidate_symbols,),
        )
        for symbol, name in cur.fetchall():
            code = korean_raw_code(symbol)
            if code in codes and name:
                details_by_code[code] = {
                    "symbol": str(symbol).upper(),
                    "name": str(name).strip(),
                }
        cur.execute(
            """SELECT DISTINCT ON (symbol) symbol,strategy_snapshot->>'instrument_name'
               FROM paper_trades
               WHERE symbol = ANY(%s)
                 AND COALESCE(strategy_snapshot->>'instrument_name','') <> ''
               ORDER BY symbol,id DESC""",
            (candidate_symbols,),
        )
        for symbol, name in cur.fetchall():
            code = korean_raw_code(symbol)
            if code in codes and name:
                details_by_code[code] = {
                    "symbol": str(symbol).upper(),
                    "name": str(name).strip(),
                }
    except Exception:
        # Names are presentation metadata. A legacy schema or transient DB
        # read failure must not make the account/engine endpoint unavailable.
        try:
            conn.rollback()
        except Exception:
            pass
    finally:
        cur.close()
        conn.close()

    for code, details in details_by_code.items():
        symbol = details.get("symbol") or ""
        name = details.get("name") or ""
        if symbol.endswith((".KS", ".KQ")) and name:
            KOREA_SYMBOL_NAME_CACHE[symbol] = name
    payload["broker_account"] = apply_korean_broker_symbol_names(broker, details_by_code)
    return payload


def enrich_korean_paper_payload(payload: dict[str, Any]) -> dict[str, Any]:
    account = payload.get("account") or {}
    if str(account.get("market") or "").upper() != "KR":
        return payload
    for key in ("positions", "trades"):
        rows = payload.get(key) or []
        if isinstance(rows, list):
            payload[key] = enrich_korean_tick_names(rows)
    return payload


def realtime_bars_payload(state: DashboardState, symbol: str, limit: int) -> dict[str, Any]:
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    sink = PostgresSink(state.database_url)
    try:
        points = sink.bars(symbol, limit=limit)
        return {"symbol": symbol, "provider": "PostgreSQL bars_1m", "points": points}
    finally:
        sink.close()


def chart_payload(state: DashboardState, symbol: str, exchange: str, chart_type: str, limit: int) -> dict[str, Any]:
    if chart_type in {"minute", "1m", "min"}:
        payload = minute_chart_payload(state, symbol, exchange, interval=1, range_days=7)
        payload["chart_type"] = "minute"
        return payload
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    sink = PostgresSink(state.database_url)
    try:
        if chart_type in {"tick", "ticks"}:
            return {"symbol": symbol, "chart_type": "tick", "provider": "PostgreSQL ticks", "points": tick_chart_points(sink, symbol, limit)}
        if chart_type in {"day", "daily", "1d"}:
            return {"symbol": symbol, "chart_type": "day", "provider": "PostgreSQL daily aggregate", "points": daily_chart_points(sink, symbol, limit)}
        raise ValueError(f"Unsupported chart type: {chart_type}")
    finally:
        sink.close()


def tick_chart_points(sink: PostgresSink, symbol: str, limit: int) -> list[dict[str, Any]]:
    cur = sink.conn.cursor()
    try:
        cur.execute(
            """
            SELECT ts, symbol, exchange, price, volume, raw->>'session'
            FROM ticks
            WHERE symbol = %s
            ORDER BY ts DESC
            LIMIT %s
            """,
            (symbol.upper(), limit),
        )
        rows = list(cur.fetchall())
        rows.reverse()
        return [
            {
                "time": row[0].isoformat(),
                "symbol": row[1],
                "exchange": row[2],
                "price": float(row[3]),
                "close": float(row[3]),
                "volume": float(row[4]) if row[4] is not None else None,
                "session": row[5],
            }
            for row in rows
        ]
    finally:
        cur.close()


def daily_chart_points(sink: PostgresSink, symbol: str, limit: int) -> list[dict[str, Any]]:
    cur = sink.conn.cursor()
    try:
        cur.execute(
            """
            SELECT day, symbol, exchange, open, high, low, close, volume
            FROM (
                SELECT
                    date_trunc('day', bucket) AS day,
                    symbol,
                    max(exchange) AS exchange,
                    (array_agg(open ORDER BY bucket ASC))[1] AS open,
                    max(high) AS high,
                    min(low) AS low,
                    (array_agg(close ORDER BY bucket DESC))[1] AS close,
                    sum(COALESCE(volume, 0)) AS volume
                FROM bars_1m
                WHERE symbol = %s
                GROUP BY date_trunc('day', bucket), symbol
                ORDER BY day DESC
                LIMIT %s
            ) q
            ORDER BY day ASC
            """,
            (symbol.upper(), limit),
        )
        return [
            {
                "time": row[0].isoformat(),
                "symbol": row[1],
                "exchange": row[2],
                "open": float(row[3]),
                "high": float(row[4]),
                "low": float(row[5]),
                "price": float(row[6]),
                "close": float(row[6]),
                "volume": float(row[7]) if row[7] is not None else None,
            }
            for row in cur.fetchall()
        ]
    finally:
        cur.close()


def market_trade_zone(market: str) -> ZoneInfo | timezone:
    return ET if str(market).upper() == "US" else KST


def normalize_trade_date(value: str | date | None, market: str) -> date:
    """Normalize a UI date to the selected market's local calendar date."""
    zone = market_trade_zone(market)
    today = datetime.now(zone).date()
    if value in (None, ""):
        return today
    if isinstance(value, date):
        selected = value
    else:
        try:
            selected = date.fromisoformat(str(value).strip())
        except ValueError as exc:
            raise ValueError("date must use YYYY-MM-DD") from exc
    if selected > today:
        raise ValueError("future trade dates are not available")
    return selected


def paper_trade_dates(database_url: str, account_ids: list[str], market: str) -> list[str]:
    """Return the dates that can be selected in the paper trade calendar."""
    if not database_url or not account_ids:
        return []
    store = PaperStore(database_url, account_ids[0])
    zone = "America/New_York" if str(market).upper() == "US" else "Asia/Seoul"
    try:
        cur = store.conn.cursor()
        try:
            cur.execute(
                """
                SELECT DISTINCT ((ts AT TIME ZONE %s)::date)::text
                FROM paper_trades
                WHERE account_id = ANY(%s)
                ORDER BY 1 DESC
                """,
                (zone, account_ids),
            )
            return sorted({str(row[0]) for row in cur.fetchall() if row and row[0]}, reverse=True)
        finally:
            cur.close()
    finally:
        store.close()


def kis_fill_trade_dates(database_url: str, market: str) -> list[str]:
    """Return KIS fill-ledger dates for disabling empty execution days."""
    if not database_url:
        return []
    parsed = urlparse(database_url)
    conn = None
    cur = None
    try:
        conn = pg8000.dbapi.connect(
            user=parsed.username,
            password=parsed.password,
            host=parsed.hostname,
            port=parsed.port or 5432,
            database=parsed.path.lstrip("/"),
        )
        cur = conn.cursor()
        cur.execute(
            """
            SELECT DISTINCT ((executed_at AT TIME ZONE %s)::date)::text
            FROM kis_fill_ledger
            WHERE market=%s
            ORDER BY 1 DESC
            """,
            (
                "America/New_York" if str(market).upper() == "US" else "Asia/Seoul",
                str(market).upper(),
            ),
        )
        return [str(row[0]) for row in cur.fetchall() if row and row[0]]
    except Exception:
        return []
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()


def live_trade_dates(database_url: str, market: str) -> list[str]:
    """Return dates present in the local live-order audit ledger."""
    table = "kiwoom_us_live_order_ledger" if str(market).upper() == "US" else "kiwoom_kr_live_auto_ledger"
    zone = "America/New_York" if str(market).upper() == "US" else "Asia/Seoul"
    if not database_url:
        return []
    parsed = urlparse(database_url)
    conn = None
    cur = None
    try:
        conn = pg8000.dbapi.connect(user=parsed.username, password=parsed.password, host=parsed.hostname, port=parsed.port or 5432, database=parsed.path.lstrip("/"))
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT DISTINCT ((created_at AT TIME ZONE %s)::date)::text
              FROM {table}
             WHERE status IN ('FILLED','PARTIAL','PARTIALLY_FILLED')
             ORDER BY 1 DESC
            """,
            (zone,),
        )
        return [str(row[0]) for row in cur.fetchall() if row and row[0]]
    except Exception:
        return []
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()


def live_ledger_trades(database_url: str, market: str, trade_date: date) -> list[dict[str, Any]]:
    """Provide historical filled rows when the broker's live TR is day-scoped."""
    table = "kiwoom_us_live_order_ledger" if str(market).upper() == "US" else "kiwoom_kr_live_auto_ledger"
    zone = ET if str(market).upper() == "US" else KST
    start = datetime.combine(trade_date, datetime.min.time(), tzinfo=zone)
    end = start + timedelta(days=1)
    if not database_url:
        return []
    parsed = urlparse(database_url)
    conn = None
    cur = None
    try:
        conn = pg8000.dbapi.connect(user=parsed.username, password=parsed.password, host=parsed.hostname, port=parsed.port or 5432, database=parsed.path.lstrip("/"))
        cur = conn.cursor()
        if str(market).upper() == "US":
            cur.execute(
                f"""
                SELECT created_at,side,symbol,quantity,COALESCE(reference_price,limit_price),status,order_no,error
                  FROM {table}
                 WHERE created_at >= %s AND created_at < %s
                   AND status IN ('FILLED','PARTIAL','PARTIALLY_FILLED')
                 ORDER BY created_at DESC,id DESC
                """,
                (start.astimezone(timezone.utc), end.astimezone(timezone.utc)),
            )
        else:
            cur.execute(
                f"""
                SELECT created_at,side,symbol,quantity,reference_price,status,order_no,error
                  FROM {table}
                 WHERE created_at >= %s AND created_at < %s
                   AND status IN ('FILLED','PARTIAL','PARTIALLY_FILLED')
                 ORDER BY created_at DESC,id DESC
                """,
                (start.astimezone(timezone.utc), end.astimezone(timezone.utc)),
            )
        currency = "USD" if str(market).upper() == "US" else "KRW"
        return [
            {
                "time": row[0].isoformat(), "side": str(row[1] or "").upper(),
                "symbol": str(row[2] or ""), "name": str(row[2] or ""),
                "qty": float(row[3] or 0), "price": float(row[4] or 0),
                "entry_price": None, "realized_pnl": None,
                "order_no": row[6] or "", "status": row[5] or "FILLED",
                "reason": "로컬 실계좌 체결 원장", "currency": currency,
            }
            for row in cur.fetchall()
        ]
    except Exception:
        return []
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()


def attach_live_trade_history(
    payload: dict[str, Any], database_url: str, market: str, selected_value: str | None
) -> dict[str, Any]:
    selected = normalize_trade_date(selected_value, market)
    today = datetime.now(market_trade_zone(market)).date()
    dates = live_trade_dates(database_url, market)
    if selected == today and payload.get("trades"):
        dates = sorted(set(dates) | {today.isoformat()}, reverse=True)
    if selected != today:
        payload["trades"] = live_ledger_trades(database_url, market, selected)
        payload["trade_source"] = "local_fill_ledger"
    else:
        payload["trade_source"] = "broker"
    payload["trade_date"] = selected.isoformat()
    payload["trade_dates"] = dates
    return payload


def account_market(database_url: str, account_id: str) -> str:
    store = PaperStore(database_url, account_id)
    try:
        return str((store.account() or {}).get("market") or "US").upper()
    finally:
        store.close()


def paper_status(
    state: DashboardState,
    account_ids: list[str] | None = None,
    *,
    market: str | None = None,
    trade_date: str | date | None = None,
) -> dict[str, Any]:
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    account_ids = active_paper_account_ids(state.database_url) if account_ids is None else account_ids
    if not account_ids:
        return empty_paper_status()
    market_code = str(market or "").upper()
    if market_code not in {"KR", "US"}:
        market_code = str(account_ids and account_market(state.database_url, account_ids[0]) or "US").upper()
    selected_date = normalize_trade_date(trade_date, market_code)
    available_dates = paper_trade_dates(state.database_url, account_ids, market_code)
    today = datetime.now(market_trade_zone(market_code)).date()
    if len(account_ids) > 1:
        payload = attach_kiwoom_mock_balance(
            multi_paper_status(
                state,
                account_ids,
                trade_date=selected_date,
                market=market_code,
            )
        )
        market = str((payload.get("account") or {}).get("market") or "US").upper()
        payload["broker_orders"] = recent_kiwoom_order_attempts(
            state.database_url,
            market,
            account_ids,
            limit=500,
        )
        if market == "KR":
            payload = enrich_korean_broker_payload(payload, state.database_url)
        payload = attach_broker_strategy_allocations(payload)
    else:
        store = PaperStore(state.database_url, account_ids[0] if account_ids else ACCOUNT_ID)
        try:
            payload = enrich_korean_paper_payload(
                paper_status_payload(store, trade_date=selected_date, market=market_code)
            )
            payload["account"] = paper_account_runtime(payload)
            payload["accounts"] = [payload["account"]]
            positions = payload.get("positions") or []
            if positions:
                sink = PostgresSink(state.database_url)
                try:
                    ticks = sink.latest_ticks([position["symbol"] for position in positions])
                    latest = {tick["symbol"]: tick for tick in ticks}
                finally:
                    sink.close()
                for position in positions:
                    tick = latest.get(position["symbol"]) or {}
                    price = float(tick.get("price") or position["avg_entry"])
                    qty = float(position["qty"])
                    entry = float(position["avg_entry"])
                    value = qty * price
                    pnl = (price - entry) * qty
                    position["current_price"] = price
                    position["market_value"] = value
                    position["position_pnl"] = pnl
                    position["return_pct"] = ((price / entry) - 1) * 100 if entry else 0
                    position["price_time"] = tick.get("time")
                    position["session"] = tick.get("session")
            payload = attach_kiwoom_mock_balance(payload)
            market = str((payload.get("account") or {}).get("market") or market_code).upper()
            payload["broker_orders"] = recent_kiwoom_order_attempts(
                state.database_url,
                market,
                account_ids,
                limit=500,
            )
            if market == "KR":
                payload = enrich_korean_broker_payload(payload, state.database_url)
            payload = attach_broker_strategy_allocations(payload)
        finally:
            store.close()

    payload["trade_date"] = selected_date.isoformat()
    payload["trade_dates"] = available_dates
    payload["trade_source"] = "broker" if selected_date == today else "paper_ledger"
    return payload


def empty_paper_status() -> dict[str, Any]:
    return {
        "time": now_kst(),
        "account": {
            "account_id": "none",
            "starting_cash": 0,
            "cash": 0,
            "realized_pnl": 0,
            "created_at": now_kst(),
            "updated_at": now_kst(),
        },
        "accounts": [],
        "positions": [],
        "trades": [],
        "snapshot": {
            "time": now_kst(),
            "cash": 0,
            "equity": 0,
            "position_value": 0,
            "unrealized_pnl": 0,
            "open_positions": 0,
            "top_candidate": None,
        },
    }


def active_paper_account_ids(database_url: str) -> list[str]:
    store = PaperStore(database_url)
    try:
        cur = store.conn.cursor()
        try:
            # US continues to expose its established sleeves.  KR exposes only
            # the strategy set selected for the next engine run, preserving old
            # account rows for audit without mixing them into current allocation.
            strategy_ids = [strategy.account_id for strategy in STRATEGIES]
            strategy_ids.extend(strategy.account_id for strategy in selected_kr_strategies())
            cur.execute(
                "SELECT account_id FROM paper_accounts WHERE account_id = ANY(%s) ORDER BY account_id",
                (strategy_ids,),
            )
            rows = [row[0] for row in cur.fetchall()]
        finally:
            cur.close()
    finally:
        store.close()
    return rows or [ACCOUNT_ID]


def account_ids_for_market(database_url: str, account_ids: list[str], market: str) -> list[str]:
    normalized = market.upper()
    if normalized not in {"US", "KR"}:
        raise ValueError("market must be US or KR")
    if not account_ids:
        return []
    store = PaperStore(database_url)
    try:
        cur = store.conn.cursor()
        try:
            cur.execute(
                "SELECT account_id FROM paper_accounts WHERE account_id = ANY(%s) AND market = %s ORDER BY account_id",
                (account_ids, normalized),
            )
            return [row[0] for row in cur.fetchall()]
        finally:
            cur.close()
    finally:
        store.close()


def paper_account_runtime(payload: dict[str, Any]) -> dict[str, Any]:
    account = dict(payload.get("account") or {})
    snapshot = payload.get("snapshot") or {}
    last_snapshot_at = snapshot.get("time")
    age_seconds: float | None = None
    if last_snapshot_at:
        try:
            last_snapshot = datetime.fromisoformat(str(last_snapshot_at))
            if last_snapshot.tzinfo is None:
                last_snapshot = last_snapshot.replace(tzinfo=KST)
            age_seconds = max(0.0, (datetime.now(KST) - last_snapshot.astimezone(KST)).total_seconds())
        except ValueError:
            pass
    account["last_snapshot_at"] = last_snapshot_at
    account["runtime_age_seconds"] = round(age_seconds, 1) if age_seconds is not None else None
    if not account.get("trading_enabled", True):
        account["runtime_status"] = "off"
    else:
        strategy = next((row for row in ALL_STRATEGIES if row.account_id == account.get("account_id")), None)
        if strategy is not None and not paper_snapshot_allowed(strategy=strategy):
            account["runtime_status"] = "market_closed"
        else:
            if age_seconds is not None and age_seconds <= PAPER_RUNTIME_DELAY_SECONDS:
                account["runtime_status"] = "running"
            elif age_seconds is not None and age_seconds <= PAPER_RUNTIME_TIMEOUT_SECONDS:
                account["runtime_status"] = "delayed"
            else:
                account["runtime_status"] = "stopped"
    return account


def multi_paper_status(
    state: DashboardState,
    account_ids: list[str],
    *,
    trade_date: date | None = None,
    market: str | None = None,
) -> dict[str, Any]:
    payloads = []
    stores = []
    try:
        for account_id in account_ids:
            store = PaperStore(state.database_url, account_id)
            stores.append(store)
            payloads.append(
                enrich_korean_paper_payload(
                    paper_status_payload(store, trade_date=trade_date, market=market)
                )
            )

        positions = [position for payload in payloads for position in payload.get("positions", [])]
        if positions:
            sink = PostgresSink(state.database_url)
            try:
                ticks = sink.latest_ticks([position["symbol"] for position in positions])
                latest = {tick["symbol"]: tick for tick in ticks}
            finally:
                sink.close()
            for position in positions:
                tick = latest.get(position["symbol"]) or {}
                price = float(tick.get("price") or position["avg_entry"])
                qty = float(position["qty"])
                entry = float(position["avg_entry"])
                position["current_price"] = price
                position["market_value"] = qty * price
                position["position_pnl"] = (price - entry) * qty
                position["return_pct"] = ((price / entry) - 1) * 100 if entry else 0
                position["price_time"] = tick.get("time")
                position["session"] = tick.get("session")

        accounts = [paper_account_runtime(payload) for payload in payloads]
        snapshots = [payload.get("snapshot") or {} for payload in payloads]
        starting_cash = sum(float(account.get("starting_cash") or 0) for account in accounts)
        cash = sum(float(account.get("cash") or 0) for account in accounts)
        equity = sum(float(snapshot.get("equity") or account.get("cash") or 0) for account, snapshot in zip(accounts, snapshots))
        position_value = sum(float(snapshot.get("position_value") or 0) for snapshot in snapshots)
        unrealized = sum(float(snapshot.get("unrealized_pnl") or 0) for snapshot in snapshots)
        trades = []
        for payload in payloads:
            account_id = (payload.get("account") or {}).get("account_id")
            for trade in payload.get("trades", []):
                trades.append({**trade, "account_id": account_id})
        trades.sort(key=lambda row: row.get("time", ""), reverse=True)
        return {
            "time": now_kst(),
            "account": {
                "account_id": "paper-3-strategy",
                "starting_cash": starting_cash,
                "cash": cash,
                "realized_pnl": sum(float(account.get("realized_pnl") or 0) for account in accounts),
                "market": accounts[0].get("market", "US") if accounts else "US",
                "currency": accounts[0].get("currency", "USD") if accounts else "USD",
                "created_at": min((account.get("created_at") for account in accounts if account.get("created_at")), default=now_kst()),
                "updated_at": max((account.get("updated_at") for account in accounts if account.get("updated_at")), default=now_kst()),
            },
            "accounts": accounts,
            "positions": positions,
            "trades": trades[:200],
            "snapshot": {
                "time": now_kst(),
                "cash": cash,
                "equity": equity,
                "position_value": position_value,
                "unrealized_pnl": unrealized,
                "open_positions": len(positions),
                "top_candidate": None,
            },
        }
    finally:
        for store in stores:
            store.close()


def _manual_ledger_state(database_url: str, market: str, paper_trade_id: int) -> dict[str, Any] | None:
    """Read the broker executor state for one manual paper intent."""
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    conn.autocommit = True
    table = "kiwoom_us_mock_order_ledger" if market.upper() == "US" else "kiwoom_mock_order_ledger"
    cur = conn.cursor()
    try:
        extra = ",filled_quantity,remaining_quantity" if market.upper() == "US" else ",NULL,NULL"
        cur.execute(
            f"SELECT status,order_no,error{extra} FROM {table} WHERE paper_trade_id=%s",
            (paper_trade_id,),
        )
        row = cur.fetchone()
        if row is None:
            return None
        return {
            "status": str(row[0] or ""),
            "order_no": row[1],
            "error": row[2],
            "filled_quantity": float(row[3]) if row[3] is not None else None,
            "remaining_quantity": float(row[4]) if row[4] is not None else None,
        }
    except Exception:
        return None
    finally:
        cur.close()
        conn.close()


def _latest_paper_trade_id(store: PaperStore, account_id: str, symbol: str, side: str) -> int:
    cur = store.conn.cursor()
    try:
        cur.execute(
            """SELECT id FROM paper_trades
               WHERE account_id=%s AND symbol=%s AND side=%s
               ORDER BY id DESC LIMIT 1""",
            (account_id, symbol, side.upper()),
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("manual paper intent was not recorded")
        return int(row[0])
    finally:
        cur.close()


def _wait_manual_order(database_url: str, market: str, paper_trade_id: int, timeout_seconds: float = 60.0) -> dict[str, Any]:
    # Keep strategy accounts paused while a manual order is still only
    # submitted or partially filled.  Resuming on SUBMITTED allowed the next
    # strategy cycle to consume the same cash before the user's order settled.
    terminal = {
        "FILLED", "PARTIALLY_FILLED", "REJECTED", "BLOCKED",
        "UNKNOWN", "CANCELLED", "EXPIRED",
    }
    deadline = time.monotonic() + max(1.0, timeout_seconds)
    latest: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        latest = _manual_ledger_state(database_url, market, paper_trade_id)
        if latest and latest.get("status") in terminal:
            return latest
        time.sleep(1.0)
    return latest or {"status": "PENDING", "order_no": None, "error": "executor response timeout"}


def manual_paper_buy(state: DashboardState, body: dict[str, Any]) -> dict[str, Any]:
    """Create a manual paper BUY while pausing the market strategy accounts."""
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    account_id = str(body.get("account_id") or "").strip()
    symbol = str(body.get("symbol") or "").strip().upper()
    if not account_id or not symbol:
        raise ValueError("account_id and symbol are required")
    store = PaperStore(state.database_url, account_id)
    previous: dict[str, bool] = {}
    try:
        account = store.account()
        market = str(account.get("market") or "US").upper()
        if market not in {"US", "KR"}:
            raise ValueError("unsupported paper market")
        previous = pause_paper_engines(state.database_url, market)
        sink = PostgresSink(state.database_url)
        try:
            ticks = sink.latest_ticks([symbol])
        finally:
            sink.close()
        tick = ticks[0] if ticks else {}
        quote = Decimal(str(body.get("price") or tick.get("price") or 0))
        if quote <= 0:
            raise ValueError(f"no current quote for {symbol}")
        exchange = str(body.get("exchange") or ("ND" if market == "US" else "KRX")).upper()
        metrics = {
            "manual": True,
            "manual_requested_at": datetime.now(KST).isoformat(),
            "source": "user-full-buy" if bool(body.get("full_buy", True)) else "user-manual-buy",
            "symbol": symbol,
            "exchange": exchange,
            "strategy": str(body.get("strategy") or "scalp-fast"),
            "account_id": account_id,
            "quote_price": quote,
            "instrument_name": str(body.get("name") or symbol),
            "manual_concentrated_position": bool(body.get("full_buy", True)),
            "manual_no_add": bool(body.get("full_buy", True)),
        }
        if str(body.get("manual_profile") or "").strip().lower() == "ultra-scalp":
            metrics.update(
                {
                    "manual_profile": "ultra-scalp",
                    "manual_min_hold_minutes": 1,
                    "manual_stagnant_min_hold_minutes": 1,
                    "manual_stop_loss_pct": "0.008",
                }
            )
        candidate = Candidate(symbol, exchange, "HOT", Decimal("999"), quote, metrics)
        cash = Decimal(str(account.get("cash") or 0))
        budget_raw = body.get("notional")
        budget = Decimal(str(budget_raw)) if budget_raw not in (None, "") else cash
        if not store.buy(candidate, cash, "manual-full-buy: " + symbol, budget):
            raise ValueError(f"insufficient orderable cash for {symbol}")
        paper_trade_id = _latest_paper_trade_id(store, account_id, symbol, "BUY")
        broker_state = _wait_manual_order(state.database_url, market, paper_trade_id)
        return {
            "time": now_kst(),
            "account_id": account_id,
            "symbol": symbol,
            "paper_trade_id": paper_trade_id,
            "status": broker_state.get("status", "PENDING").lower(),
            "order_no": broker_state.get("order_no"),
            "error": broker_state.get("error"),
            "filled_quantity": broker_state.get("filled_quantity"),
            "remaining_quantity": broker_state.get("remaining_quantity"),
        }
    finally:
        store.close()
        resume_paper_engines(state.database_url, previous)


def close_paper_position(state: DashboardState, body: dict[str, Any]) -> dict[str, Any]:
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    account_id = str(body.get("account_id", "")).strip()
    symbol = str(body.get("symbol", "")).strip().upper()
    if not account_id:
        raise ValueError("account_id is required")
    if not symbol:
        raise ValueError("symbol is required")

    store = PaperStore(state.database_url, account_id)
    previous: dict[str, bool] = {}
    market = "US"
    try:
        if hasattr(store, "account"):
            account = store.account()
            market = str(account.get("market") or "US").upper()
            previous = pause_paper_engines(state.database_url, market)
        positions = store.open_positions()
        position = next((row for row in positions if row["symbol"] == symbol), None)
        if not position:
            # A SELL intent removes the local paper row immediately, while
            # the Kiwoom order can still be pending.  Make repeated clicks
            # idempotent instead of reporting a misleading "no position".
            connection = getattr(store, "conn", None)
            if connection is not None:
                for table in ("kiwoom_us_mock_order_ledger", "kiwoom_mock_order_ledger"):
                    cur = connection.cursor()
                    try:
                        cur.execute(
                            f"""SELECT paper_trade_id,status,order_no,quantity,reason
                                FROM {table}
                                WHERE account_id=%s AND symbol=%s AND side='sell'
                                  AND status IN ('PENDING','SUBMITTED','PARTIAL','UNKNOWN')
                                ORDER BY id DESC LIMIT 1""",
                            (account_id, symbol),
                        )
                        active = cur.fetchone()
                    except Exception:
                        try:
                            connection.rollback()
                        except Exception:
                            pass
                        active = None
                    finally:
                        cur.close()
                    if active:
                        broker_state = _wait_manual_order(
                            state.database_url,
                            market,
                            int(active[0]),
                        )
                        return {
                            "time": now_kst(),
                            "account_id": account_id,
                            "symbol": symbol,
                            "qty": float(active[3] or 0),
                            "price": 0.0,
                            "reason": str(active[4] or "manual-close"),
                            "status": str(broker_state.get("status") or "already-requested").lower(),
                            "order_no": broker_state.get("order_no") or active[2],
                            "error": broker_state.get("error"),
                            "filled_quantity": broker_state.get("filled_quantity"),
                            "remaining_quantity": broker_state.get("remaining_quantity"),
                            "paper_trade_id": active[0],
                        }
            raise ValueError(f"No open position for {account_id}:{symbol}")
        sink = PostgresSink(state.database_url)
        try:
            ticks = sink.latest_ticks([symbol])
        finally:
            sink.close()
        tick = ticks[0] if ticks else {}
        price = Decimal(str(tick.get("price") or position["avg_entry"]))
        qty = Decimal(str(position["qty"]))
        # Preserve the entry's broker venue metadata.  The position table can
        # carry a generic exchange fallback in its dedicated column while the
        # strategy snapshot contains the resolved Kiwoom venue (for example,
        # VST is NY rather than ND).  Dropping this snapshot made manual exits
        # fail with Kiwoom 1903 even though the original BUY had filled.
        metrics = {
            **(position.get("strategy_snapshot") or {}),
            "symbol": symbol,
            "account_id": account_id,
            "strategy": (position.get("strategy_snapshot") or {}).get("strategy"),
            "manual": True,
            "price_time": tick.get("time"),
            "session": tick.get("session"),
        }
        store.sell(position, price, qty, "manual-close", metrics, restriction_exempt=True)
        connection = getattr(store, "conn", None)
        if connection is None:
            # Lightweight unit-test/in-memory stores have no broker executor
            # ledger.  Production PaperStore instances always take the
            # confirmed-order branch below.
            return {
                "time": now_kst(),
                "account_id": account_id,
                "symbol": symbol,
                "qty": float(qty),
                "price": float(price),
                "reason": "manual-close",
                "status": "closed",
            }
        paper_trade_id = _latest_paper_trade_id(store, account_id, symbol, "SELL")
        broker_state = _wait_manual_order(state.database_url, market, paper_trade_id)
        return {
            "time": now_kst(),
            "account_id": account_id,
            "symbol": symbol,
            "qty": float(qty),
            "price": float(price),
            "reason": "manual-close",
            "status": str(broker_state.get("status") or "pending").lower(),
            "order_no": broker_state.get("order_no"),
            "error": broker_state.get("error"),
            "filled_quantity": broker_state.get("filled_quantity"),
            "remaining_quantity": broker_state.get("remaining_quantity"),
            "paper_trade_id": paper_trade_id,
        }
    finally:
        store.close()
        if previous:
            resume_paper_engines(state.database_url, previous)


def set_paper_strategy_state(state: DashboardState, body: dict[str, Any]) -> dict[str, Any]:
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    account_id = str(body.get("account_id") or "").strip()
    enabled = body.get("enabled")
    if not account_id:
        raise ValueError("account_id is required")
    if not isinstance(enabled, bool):
        raise ValueError("enabled must be boolean")
    if account_id not in {strategy.account_id for strategy in ALL_STRATEGIES}:
        raise ValueError("unknown strategy account")
    store = PaperStore(state.database_url, account_id)
    try:
        store.ensure_account()
        store.set_trading_enabled(enabled)
        payload = paper_status_payload(store)
        account = paper_account_runtime(payload)
        return {
            "time": now_kst(),
            "account_id": account_id,
            "enabled": account["trading_enabled"],
            "runtime_status": account["runtime_status"],
            "last_snapshot_at": account["last_snapshot_at"],
        }
    finally:
        store.close()


def kiwoom_broker_return_symbols(
    broker: dict[str, Any],
    *,
    cutoff: datetime | None = None,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    """Return ticker summaries for trades in the current market day only.

    The broker snapshot can contain fills and positions carried over from
    earlier sessions.  Return-chart ticker tabs are session navigation, so a
    carried position must not keep an old ticker visible unless that symbol
    was actually traded again after ``cutoff``.
    """
    summaries: dict[str, dict[str, Any]] = {}
    for trade in broker.get("trades") or []:
        trade_time = parse_broker_timestamp(trade.get("time"))
        if cutoff is not None and (trade_time is None or trade_time < cutoff):
            continue
        if end is not None and (trade_time is None or trade_time >= end):
            continue
        symbol = str(trade.get("symbol") or "").upper()
        if not symbol:
            continue
        summary = summaries.setdefault(
            symbol,
            {
                "symbol": symbol,
                "open": False,
                "pnl": 0.0,
                "cost_basis": 0.0,
                "last_trade_time": None,
            },
        )
        summary["last_trade_time"] = max(
            filter(None, [summary["last_trade_time"], trade.get("time")]),
            default=None,
        )
        if trade.get("side") == "SELL" and trade.get("realized_pnl") is not None:
            summary["pnl"] += float(trade["realized_pnl"])
            summary["cost_basis"] += float(trade.get("cost_basis") or 0)

    for position in broker.get("positions") or []:
        symbol = str(position.get("symbol") or "").upper()
        if not symbol or (cutoff is not None and symbol not in summaries):
            continue
        # A historical calendar selection must not be decorated with the
        # broker's current open positions.  The fill summary above still
        # keeps symbols traded on that date visible in the tabs.
        if end is not None and end <= datetime.now(KST):
            continue
        summary = summaries.setdefault(
            symbol,
            {
                "symbol": symbol,
                "open": False,
                "pnl": 0.0,
                "cost_basis": 0.0,
                "last_trade_time": None,
            },
        )
        summary["open"] = True
        summary["pnl"] += float(position.get("unrealized_pnl") or 0)
        summary["cost_basis"] += (
            float(position.get("quantity") or 0)
            * float(position.get("avg_price") or 0)
        )
        summary["current_price"] = float(position.get("current_price") or 0)

    result = []
    for summary in summaries.values():
        basis = float(summary.pop("cost_basis") or 0)
        summary["return_pct"] = float(summary["pnl"]) / basis * 100 if basis else 0.0
        result.append(summary)
    return sorted(result, key=lambda row: (float(row["return_pct"]), row["symbol"]), reverse=True)


def kiwoom_broker_strategy_view(
    broker: dict[str, Any],
    orders: list[dict[str, Any]],
    account_id: str,
    starting_equity: float,
) -> dict[str, Any]:
    """Project the single Kiwoom account onto one strategy's filled orders."""
    order_numbers = {
        str(order_no).lstrip("0") or "0"
        for order in orders
        if str(order.get("account_id") or "") == account_id
        and (
            float(order.get("filled_quantity") or 0) > 0
            or str(order.get("status") or "").upper() in {"FILLED", "PARTIAL", "PARTIALLY_FILLED"}
        )
        for order_no in (order.get("order_numbers") or [order.get("order_no")])
        if order_no
    }
    trades = [
        trade
        for trade in broker.get("trades") or []
        if (str(trade.get("order_no") or "").lstrip("0") or "0") in order_numbers
    ]
    inventory: dict[str, float] = {}
    for trade in sorted(trades, key=lambda row: str(row.get("time") or "")):
        symbol = str(trade.get("symbol") or "").upper()
        signed = float(trade.get("qty") or 0) * (1 if str(trade.get("side") or "").upper() == "BUY" else -1)
        inventory[symbol] = max(0.0, inventory.get(symbol, 0.0) + signed)

    positions: list[dict[str, Any]] = []
    for position in broker.get("positions") or []:
        symbol = str(position.get("symbol") or "").upper()
        actual_qty = float(position.get("quantity") or 0)
        allocated_qty = min(actual_qty, inventory.get(symbol, 0.0))
        if allocated_qty <= 0 or actual_qty <= 0:
            continue
        fraction = allocated_qty / actual_qty
        positions.append(
            {
                **position,
                "quantity": allocated_qty,
                "market_value": float(position.get("market_value") or 0) * fraction,
                "unrealized_pnl": float(position.get("unrealized_pnl") or 0) * fraction,
            }
        )
    start = max(0.0, float(starting_equity or 0))
    position_value = sum(float(position.get("market_value") or 0) for position in positions)
    unrealized_pnl = sum(float(position.get("unrealized_pnl") or 0) for position in positions)
    realized_pnl = sum(float(trade.get("realized_pnl") or 0) for trade in trades)
    # A strategy's cash is its starting allocation less the cost basis of
    # positions it still owns, plus realized P/L.  Do not derive cash from
    # order turnover: treating every BUY notional as a loss makes a strategy
    # appear down 50% (or worse) simply because it traded frequently.
    open_cost_basis = sum(
        float(position.get("quantity") or 0)
        * float(position.get("avg_price") or 0)
        for position in positions
    )
    cash = max(0.0, start + realized_pnl - open_cost_basis)
    equity = cash + position_value
    total_pnl = realized_pnl + unrealized_pnl
    return {
        **broker,
        "starting_equity": start,
        "cash": cash,
        "orderable_cash": cash,
        "equity": equity,
        "position_value": position_value,
        "realized_pnl": realized_pnl,
        "unrealized_pnl": unrealized_pnl,
        "total_pnl": total_pnl,
        "return_pct": total_pnl / start * 100 if start else 0.0,
        "broker_return_pct": total_pnl / start * 100 if start else 0.0,
        "positions": positions,
        "trades": trades,
        "strategy_account_id": account_id,
    }


def kiwoom_broker_strategy_allocations(
    broker: dict[str, Any],
    orders: list[dict[str, Any]],
    starting_equities: dict[str, float],
) -> dict[str, dict[str, Any]]:
    """Allocate one broker balance across strategies without double counting."""
    views = {
        account_id: kiwoom_broker_strategy_view(broker, orders, account_id, starting)
        for account_id, starting in starting_equities.items()
    }
    actual_positions = {
        str(position.get("symbol") or "").upper(): position
        for position in broker.get("positions") or []
    }
    rows_by_symbol: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    for account_id, view in views.items():
        for position in view.get("positions") or []:
            rows_by_symbol.setdefault(str(position.get("symbol") or "").upper(), []).append((account_id, position))

    allocated: dict[str, list[dict[str, Any]]] = {account_id: [] for account_id in views}
    for symbol, rows in rows_by_symbol.items():
        actual_qty = float((actual_positions.get(symbol) or {}).get("quantity") or 0)
        raw_qty = sum(float(position.get("quantity") or 0) for _, position in rows)
        scale = min(1.0, actual_qty / raw_qty) if raw_qty > 0 and actual_qty > 0 else 0.0
        for account_id, position in rows:
            quantity = float(position.get("quantity") or 0) * scale
            if quantity <= 0:
                continue
            fraction = quantity / float(position.get("quantity") or 1)
            allocated[account_id].append(
                {
                    **position,
                    "quantity": quantity,
                    "market_value": float(position.get("market_value") or 0) * fraction,
                    "unrealized_pnl": float(position.get("unrealized_pnl") or 0) * fraction,
                }
            )

    raw_cash_total = sum(float(view.get("cash") or 0) for view in views.values())
    total_start = sum(float(starting or 0) for starting in starting_equities.values())
    allocated_position_value = sum(
        float(position.get("market_value") or 0)
        for positions in allocated.values()
        for position in positions
    )
    cash_adjustment = float(broker.get("equity") or 0) - allocated_position_value - raw_cash_total
    for account_id, view in views.items():
        start = float(starting_equities.get(account_id) or 0)
        positions = allocated[account_id]
        cash = max(0.0, float(view.get("cash") or 0) + (cash_adjustment * start / total_start if total_start else 0.0))
        position_value = sum(float(position.get("market_value") or 0) for position in positions)
        unrealized = sum(float(position.get("unrealized_pnl") or 0) for position in positions)
        equity = cash + position_value
        total_pnl = equity - start
        view.update(
            {
                "cash": cash,
                "orderable_cash": cash,
                "equity": equity,
                "position_value": position_value,
                "unrealized_pnl": unrealized,
                "total_pnl": total_pnl,
                "return_pct": total_pnl / start * 100 if start else 0.0,
                "broker_return_pct": total_pnl / start * 100 if start else 0.0,
                "positions": positions,
            }
        )
    return views


def kiwoom_broker_return_points(
    broker: dict[str, Any],
    *,
    symbol: str | None = None,
    limit: int = 1000,
    cutoff: datetime | None = None,
    end: datetime | None = None,
    include_live: bool = True,
) -> list[dict[str, Any]]:
    normalized_symbol = str(symbol or "").upper()

    def in_range(row: dict[str, Any]) -> bool:
        if cutoff is None:
            return True
        try:
            value = datetime.fromisoformat(str(row.get("time") or ""))
        except ValueError:
            return False
        if value.tzinfo is None:
            value = value.replace(tzinfo=KST)
        if value < cutoff:
            return False
        return end is None or value < end

    events = sorted(
        [
            trade
            for trade in broker.get("trades") or []
            if (not normalized_symbol or str(trade.get("symbol") or "").upper() == normalized_symbol)
            and in_range(trade)
        ],
        key=lambda row: (str(row.get("time") or ""), str(row.get("order_no") or "")),
    )
    if not events and (normalized_symbol or not include_live):
        return []

    starting_equity = float(broker.get("starting_equity") or 0)
    cumulative_pnl = 0.0
    invested_basis = 0.0
    points = []
    for trade in events:
        side = str(trade.get("side") or "").upper()
        commission = float(trade.get("commission") or 0)
        if side == "BUY":
            cumulative_pnl -= commission
            invested_basis += float(trade.get("notional") or 0) + commission
        elif trade.get("realized_pnl") is not None:
            # The buy commission was already reflected at the BUY event.
            cumulative_pnl += float(trade["realized_pnl"]) + float(
                trade.get("entry_commission") or 0
            )
        denominator = invested_basis if normalized_symbol else starting_equity
        points.append(
            {
                "time": trade.get("time"),
                "equity": starting_equity + cumulative_pnl if not normalized_symbol else 0.0,
                "pnl": cumulative_pnl,
                "return_pct": cumulative_pnl / denominator * 100 if denominator else 0.0,
                "cash": 0.0,
                "position_value": 0.0,
                "unrealized_pnl": 0.0,
                "open_positions": 0,
            }
        )

    # The account summary is authoritative for the current balance.  Append a
    # live balance point only when it differs from the last fill point.  This
    # keeps the chart's latest value equal to the account equity (including
    # unrealized P/L) without emitting duplicate points while the balance is
    # unchanged.
    if include_live and not normalized_symbol and starting_equity > 0 and broker.get("time"):
        parsed_live_time = parse_broker_timestamp(broker.get("time"))
        if parsed_live_time is not None and cutoff is not None and parsed_live_time < cutoff:
            return points[-max(1, min(limit, 10000)) :]
        if parsed_live_time is not None and end is not None and parsed_live_time >= end:
            return points[-max(1, min(limit, 10000)) :]
        if parsed_live_time is not None:
            live_time = parsed_live_time.isoformat()
        else:
            # The dashboard account payload historically used a human-readable
            # ``... KST`` timestamp.  Return an ISO timestamp here so the
            # normal minute/day compactor does not silently discard the live
            # balance point.
            live_time = datetime.now(KST).isoformat()
        current_equity = float(broker.get("equity") or starting_equity)
        current_pnl = current_equity - starting_equity
        current_return = current_pnl / starting_equity * 100
        live_point = {
            "time": live_time,
            "equity": current_equity,
            "pnl": current_pnl,
            "return_pct": current_return,
            "cash": float(broker.get("cash") or 0),
            "position_value": float(broker.get("position_value") or 0),
            "unrealized_pnl": float(broker.get("unrealized_pnl") or 0),
            "open_positions": len(broker.get("positions") or []),
        }
        previous = points[-1] if points else None
        same_balance = previous and all(
            abs(float(previous.get(key) or 0) - float(live_point.get(key) or 0)) < 1e-9
            for key in ("equity", "pnl", "return_pct", "cash", "position_value", "unrealized_pnl", "open_positions")
        )
        if not same_balance:
            points.append(live_point)
    return points[-max(1, min(limit, 10000)) :]


def parse_broker_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=KST)
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        try:
            parsed = datetime.strptime(text, "%Y-%m-%d %H:%M:%S KST").replace(tzinfo=KST)
        except ValueError:
            return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=KST)


def persist_kiwoom_broker_equity_snapshot(
    database_url: str,
    market: str,
    broker: dict[str, Any],
    *,
    account_id: str = "",
) -> bool:
    """Persist one authoritative broker-balance point per market minute."""
    if not database_url or not broker.get("connected") or broker.get("stale"):
        return False
    ts = parse_broker_timestamp(broker.get("time"))
    if ts is None:
        return False
    ts = ts.astimezone(KST)
    strategy = next((row for row in ALL_STRATEGIES if row.market == market.upper()), None)
    if not paper_snapshot_allowed(ts, strategy):
        return False
    cutoff = returns_minute_cutoff(ts, market)
    active_trade = False
    for trade in broker.get("trades") or []:
        try:
            trade_time = datetime.fromisoformat(str(trade.get("time") or ""))
        except ValueError:
            continue
        if trade_time.tzinfo is None:
            trade_time = trade_time.replace(tzinfo=KST)
        if trade_time >= cutoff:
            active_trade = True
            break
    if not broker.get("positions") and not active_trade:
        return False

    starting_equity = float(broker.get("starting_equity") or 0)
    equity = float(broker.get("equity") or starting_equity)
    total_pnl = float(
        broker.get("total_pnl")
        if broker.get("total_pnl") is not None
        else equity - starting_equity
    )
    bucket = ts.replace(second=0, microsecond=0)
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    conn.autocommit = True
    cur = conn.cursor()
    try:
        cur.execute(
            """
            INSERT INTO kiwoom_broker_equity_snapshots
                (market,account_id,bucket,ts,starting_equity,cash,equity,position_value,
                 realized_pnl,unrealized_pnl,total_pnl,open_positions,source)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (market,account_id,bucket) DO UPDATE SET
                ts=EXCLUDED.ts,
                starting_equity=EXCLUDED.starting_equity,
                cash=EXCLUDED.cash,
                equity=EXCLUDED.equity,
                position_value=EXCLUDED.position_value,
                realized_pnl=EXCLUDED.realized_pnl,
                unrealized_pnl=EXCLUDED.unrealized_pnl,
                total_pnl=EXCLUDED.total_pnl,
                open_positions=EXCLUDED.open_positions,
                source=EXCLUDED.source
            """,
            (
                market.upper(),
                account_id,
                bucket,
                ts,
                starting_equity,
                float(broker.get("cash") or 0),
                equity,
                float(broker.get("position_value") or 0),
                float(broker.get("realized_pnl") or 0),
                float(broker.get("unrealized_pnl") or 0),
                total_pnl,
                len(broker.get("positions") or []),
                str(broker.get("balance_source") or "kiwoom-mock-broker"),
            ),
        )
        return True
    finally:
        cur.close()
        conn.close()


def kiwoom_broker_equity_history(
    database_url: str,
    market: str,
    *,
    account_id: str = "",
    cutoff: datetime | None = None,
    end: datetime | None = None,
    limit: int = 10000,
    starting_equity: float = 0.0,
) -> list[dict[str, Any]]:
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    cur = conn.cursor()
    try:
        if cutoff is None:
            cur.execute(
                """
                SELECT ts,starting_equity,cash,equity,position_value,unrealized_pnl,total_pnl,open_positions
                FROM kiwoom_broker_equity_snapshots
                WHERE market=%s AND account_id=%s
                ORDER BY ts DESC LIMIT %s
                """,
                (market.upper(), account_id, max(1, min(limit, 10000))),
            )
            rows = list(reversed(cur.fetchall()))
        else:
            end_clause = " AND ts < %s" if end is not None else ""
            cur.execute(
                f"""
                SELECT ts,starting_equity,cash,equity,position_value,unrealized_pnl,total_pnl,open_positions
                FROM kiwoom_broker_equity_snapshots
                WHERE market=%s AND account_id=%s AND ts >= %s{end_clause}
                ORDER BY ts ASC LIMIT %s
                """,
                (market.upper(), account_id, cutoff, *(([end] if end is not None else [])), max(1, min(limit, 10000))),
            )
            rows = list(cur.fetchall())
    finally:
        cur.close()
        conn.close()
    canonical_start = max(0.0, float(starting_equity or 0))
    points = []
    for row in rows:
        basis = canonical_start or float(row[1])
        equity = float(row[3])
        # Equity is the broker-authoritative historical value.  Rebuild P/L
        # from the current canonical capital basis so snapshots recorded while
        # an old/missing env value was active cannot keep showing the opposite
        # sign after the summary has been corrected.
        pnl = equity - basis if basis else float(row[6])
        points.append(
            {
                "time": row[0].isoformat(),
                "cash": float(row[2]),
                "equity": equity,
                "position_value": float(row[4]),
                "unrealized_pnl": float(row[5]),
                "open_positions": int(row[7]),
                "pnl": pnl,
                "return_pct": (pnl / basis * 100) if basis else 0.0,
            }
        )
    return points


def merge_broker_return_history(
    event_points: list[dict[str, Any]],
    history_points: list[dict[str, Any]],
    starting_equity: float,
    *,
    limit: int = 10000,
) -> list[dict[str, Any]]:
    """Join pre-recorder fill events to authoritative balance snapshots."""
    if not history_points:
        return event_points[-max(1, min(limit, 10000)) :]
    try:
        first_history_time = datetime.fromisoformat(str(history_points[0].get("time") or ""))
    except ValueError:
        return history_points[-max(1, min(limit, 10000)) :]
    if first_history_time.tzinfo is None:
        first_history_time = first_history_time.replace(tzinfo=KST)
    prefix = []
    for point in event_points:
        try:
            point_time = datetime.fromisoformat(str(point.get("time") or ""))
        except ValueError:
            continue
        if point_time.tzinfo is None:
            point_time = point_time.replace(tzinfo=KST)
        if point_time < first_history_time:
            prefix.append(point)
    if prefix:
        offset = float(history_points[0].get("pnl") or 0) - float(prefix[-1].get("pnl") or 0)
        prefix = [
            {
                **point,
                "pnl": float(point.get("pnl") or 0) + offset,
                "equity": starting_equity + float(point.get("pnl") or 0) + offset,
                "return_pct": (
                    (float(point.get("pnl") or 0) + offset) / starting_equity * 100
                    if starting_equity else 0.0
                ),
            }
            for point in prefix
        ]
    return (prefix + history_points)[-max(1, min(limit, 10000)) :]


def kiwoom_broker_return_series(
    database_url: str,
    market: str,
    broker: dict[str, Any],
    *,
    interval: str,
    limit: int,
    symbol: str | None = None,
    account_id: str = "",
    cutoff: datetime | None = None,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    if cutoff is None and normalize_return_interval(interval) == "minute":
        cutoff = returns_minute_cutoff(market=market)
    if symbol:
        return kiwoom_broker_return_points(
            broker,
            symbol=symbol,
            limit=limit,
            cutoff=cutoff,
            end=end,
        )
    recorded = persist_kiwoom_broker_equity_snapshot(
        database_url,
        market,
        broker,
        account_id=account_id,
    )
    history = kiwoom_broker_equity_history(
        database_url,
        market,
        account_id=account_id,
        cutoff=cutoff,
        end=end,
        limit=limit,
        starting_equity=float(broker.get("starting_equity") or 0),
    )
    if recorded:
        # Another dashboard request can update the same minute while this
        # request is reading history.  Make the response endpoint exact by
        # replacing that minute with the balance used by this request.
        live_points = kiwoom_broker_return_points(
            {**broker, "trades": []},
            limit=1,
            cutoff=cutoff,
            end=end,
        )
        if live_points:
            live = live_points[-1]
            live_bucket = str(live.get("time") or "")[:16]
            if history and str(history[-1].get("time") or "")[:16] == live_bucket:
                history[-1] = live
            else:
                history.append(live)
    if not history:
        return kiwoom_broker_return_points(
            broker,
            limit=limit,
            cutoff=cutoff,
            end=end,
        )
    events = kiwoom_broker_return_points(
        broker,
        limit=limit,
        cutoff=cutoff,
        end=end,
        include_live=False,
    )
    return merge_broker_return_history(
        events,
        history,
        float(broker.get("starting_equity") or 0),
        limit=limit,
    )


def paper_returns(
    state: DashboardState,
    limit: int,
    symbol: str | None = None,
    interval: str = "minute",
    account_id: str | None = None,
    account_ids: list[str] | None = None,
    trade_date: str | None = None,
) -> dict[str, Any]:
    if not state.database_url:
        raise ValueError("DATABASE_URL is not configured")
    visible_ids = active_paper_account_ids(state.database_url) if account_ids is None else account_ids
    if account_id and account_id not in visible_ids:
        raise AuthError("Account access denied", 403)
    if not visible_ids:
        return {
            "time": now_kst(),
            "scope": "total",
            "symbol": symbol,
            "account_id": account_id,
            "interval": normalize_return_interval(interval),
            "start_time": None,
            "starting_cash": 0,
            "points": [],
            "symbols": [],
        }
    store = PaperStore(state.database_url, account_id or visible_ids[0])
    try:
        if account_id:
            visible_ids = [account_id]
            store.close()
            store = PaperStore(state.database_url, account_id)
        account_stores = [PaperStore(state.database_url, item) for item in visible_ids]
        try:
            accounts = [account_store.account() for account_store in account_stores]
        finally:
            for account_store in account_stores:
                account_store.close()
        account = accounts[0] if accounts else store.account()
        return_market = str(account.get("market") or "US").upper()
        starting_cash = sum(float(row.get("starting_cash") or 0) for row in accounts) if len(accounts) > 1 else float(account.get("starting_cash") or 0)
        normalized_interval = normalize_return_interval(interval)
        if trade_date:
            session_cutoff, session_end = returns_trade_date_bounds(trade_date, return_market)
        else:
            session_cutoff = returns_minute_cutoff(market=return_market) if normalized_interval == "minute" else None
            session_end = None
        if return_market == "KR" and not account_id:
            broker = kiwoom_mock_account_snapshot()
            if broker.get("connected"):
                points = kiwoom_broker_return_series(
                    state.database_url,
                    "KR",
                    broker,
                    interval=normalized_interval,
                    limit=limit,
                    symbol=symbol,
                    cutoff=session_cutoff,
                    end=session_end,
                )
                return {
                    "time": now_kst(),
                    "scope": "symbol" if symbol else "total",
                    "source": "kiwoom-mock-broker",
                    "symbol": symbol,
                    "account_id": None,
                    "interval": normalized_interval,
                    "start_time": None,
                    "starting_cash": float(broker.get("starting_equity") or 0),
                    "points": compact_return_points(
                        points,
                        interval,
                        "KR",
                        preserve_events=normalized_interval == "minute",
                    ),
                    "symbols": kiwoom_broker_return_symbols(
                        broker,
                        cutoff=session_cutoff or returns_minute_cutoff(market="KR"),
                        end=session_end,
                    ),
                }
        if return_market == "US" and not account_id:
            # The Kiwoom overseas mock account is authoritative for the US
            # page. Local paper snapshots are only strategy diagnostics and
            # must not drive the account return chart.
            broker = kiwoom_us_mock_account_snapshot()
            if broker.get("connected"):
                orders = recent_kiwoom_order_attempts(state.database_url, "US", limit=5000)
                merge_broker_ledger_trades(broker, orders)
                enrich_kiwoom_broker_trade_basis(broker, orders)
                points = kiwoom_broker_return_series(
                    state.database_url,
                    "US",
                    broker,
                    interval=normalized_interval,
                    limit=limit,
                    symbol=symbol,
                    cutoff=session_cutoff,
                    end=session_end,
                )
                return {
                    "time": now_kst(),
                    "scope": "symbol" if symbol else "total",
                    "source": "kiwoom-us-mock-broker",
                    "symbol": symbol,
                    "account_id": None,
                    "interval": normalized_interval,
                    "start_time": None,
                    "starting_cash": float(broker.get("starting_equity") or 0),
                    "points": compact_return_points(
                        points,
                        interval,
                        "US",
                        preserve_events=normalized_interval == "minute",
                    ),
                    "symbols": kiwoom_broker_return_symbols(
                        broker,
                        cutoff=session_cutoff or returns_minute_cutoff(market="US"),
                        end=session_end,
                    ),
                }
        if return_market == "US" and account_id:
            # Strategy tabs use the filled subset of the same broker account.
            # Do not fall back to local paper snapshots, which may contain
            # rejected/unfilled intents and therefore cannot describe the
            # actual Kiwoom balance.
            broker = kiwoom_us_mock_account_snapshot()
            if broker.get("connected"):
                orders = recent_kiwoom_order_attempts(state.database_url, "US", [account_id], limit=5000)
                strategy_ids = [str(row.get("account_id") or "") for row in accounts if row.get("account_id")]
                all_orders = recent_kiwoom_order_attempts(state.database_url, "US", strategy_ids, limit=5000)
                merge_broker_ledger_trades(broker, all_orders or orders)
                enrich_kiwoom_broker_trade_basis(broker, all_orders or orders)
                starting_equities = {
                    str(row.get("account_id")): float(row.get("starting_cash") or 0)
                    for row in accounts
                    if row.get("account_id")
                }
                allocations = kiwoom_broker_strategy_allocations(
                    broker,
                    all_orders or orders,
                    starting_equities or {account_id: float(account.get("starting_cash") or 0)},
                )
                broker_view = allocations.get(account_id) or kiwoom_broker_strategy_view(
                    broker, orders, account_id, float(account.get("starting_cash") or 0)
                )
                points = kiwoom_broker_return_series(
                    state.database_url,
                    "US",
                    broker_view,
                    interval=normalized_interval,
                    limit=limit,
                    symbol=symbol,
                    account_id=account_id,
                    cutoff=session_cutoff,
                    end=session_end,
                )
                return {
                    "time": now_kst(),
                    "scope": "symbol" if symbol else "account",
                    "source": "kiwoom-us-mock-broker-strategy",
                    "symbol": symbol,
                    "account_id": account_id,
                    "interval": normalized_interval,
                    "start_time": None,
                    "starting_cash": float(broker_view.get("starting_equity") or 0),
                    "points": compact_return_points(
                        points,
                        interval,
                        "US",
                        preserve_events=normalized_interval == "minute",
                    ),
                    "symbols": kiwoom_broker_return_symbols(
                        broker_view,
                        cutoff=session_cutoff or returns_minute_cutoff(market="US"),
                        end=session_end,
                    ),
                }
        symbol_cutoff = session_cutoff or returns_minute_cutoff(market=return_market)
        symbols = paper_return_symbols(store, state.database_url, cutoff=symbol_cutoff, end=session_end)
        cutoff = session_cutoff
        if not paper_return_activity(store, visible_ids, cutoff, symbol, end=session_end):
            return {
                "time": now_kst(),
                "scope": "symbol" if symbol else "total",
                "symbol": symbol,
                "account_id": account_id,
                "interval": normalized_interval,
                "start_time": cutoff.isoformat() if cutoff else None,
                "starting_cash": starting_cash,
                "points": [],
                "symbols": symbols,
            }
        if symbol:
            points = compact_return_points(symbol_return_points(store, state.database_url, symbol, limit, cutoff, session_end), interval, return_market)
            return {
                "time": now_kst(),
                "scope": "symbol",
                "symbol": symbol,
                "account_id": account_id,
                "interval": normalized_interval,
                "start_time": cutoff.isoformat() if cutoff else None,
                "starting_cash": starting_cash,
                "points": points,
                "symbols": symbols,
            }
        if len(visible_ids) > 1:
            points = multi_account_return_points(
                store,
                visible_ids,
                starting_cash,
                limit,
                cutoff,
                return_market,
                end=session_end,
            )
            return {
                "time": now_kst(),
                "scope": "total",
                "symbol": None,
                "account_id": None,
                "interval": normalized_interval,
                "start_time": cutoff.isoformat() if cutoff else None,
                "starting_cash": starting_cash,
                "points": compact_return_points(points, interval, return_market),
                "symbols": symbols,
            }
        cur = store.conn.cursor()
        session_sql = return_snapshot_session_sql("s", return_market)
        try:
            if cutoff:
                end_clause = " AND s.ts < %s" if session_end is not None else ""
                cur.execute(
                    f"""
                    SELECT s.ts, s.cash, s.equity, s.position_value, s.unrealized_pnl, s.open_positions,
                           COALESCE((SELECT SUM(t.realized_pnl) FROM paper_trades t
                                     WHERE t.account_id = s.account_id AND t.side = 'SELL' AND t.ts <= s.ts), 0)
                    FROM paper_equity_snapshots s
                    WHERE s.account_id = %s AND s.ts >= %s{end_clause} AND {session_sql}
                    ORDER BY s.id ASC
                    """,
                    (visible_ids[0] if visible_ids else store.account_id, cutoff, *(([session_end] if session_end is not None else []))),
                )
            else:
                cur.execute(
                    f"""
                    SELECT s.ts, s.cash, s.equity, s.position_value, s.unrealized_pnl, s.open_positions,
                           COALESCE((SELECT SUM(t.realized_pnl) FROM paper_trades t
                                     WHERE t.account_id = s.account_id AND t.side = 'SELL' AND t.ts <= s.ts), 0)
                    FROM paper_equity_snapshots s
                    WHERE s.account_id = %s AND {session_sql}
                    ORDER BY s.id DESC
                    LIMIT %s
                    """,
                    (visible_ids[0] if visible_ids else store.account_id, max(1, min(limit, 1000))),
                )
            rows = list(cur.fetchall())
        finally:
            cur.close()
        if not cutoff:
            rows.reverse()
        points = []
        for row in rows:
            equity = float(row[2])
            pnl = float(row[6]) + float(row[4])
            return_pct = (pnl / starting_cash * 100) if starting_cash else 0
            points.append(
                {
                    "time": row[0].isoformat(),
                    "cash": float(row[1]),
                    "equity": equity,
                    "position_value": float(row[3]),
                    "unrealized_pnl": float(row[4]),
                    "open_positions": int(row[5]),
                    "pnl": pnl,
                    "return_pct": return_pct,
                }
            )
        return {
            "time": now_kst(),
            "scope": "total",
            "symbol": None,
            "account_id": account_id,
            "interval": normalized_interval,
            "start_time": cutoff.isoformat() if cutoff else None,
            "starting_cash": starting_cash,
            "points": compact_return_points(points, interval, return_market),
            "symbols": symbols,
        }
    finally:
        store.close()


def paper_return_activity(
    store: PaperStore,
    account_ids: list[str],
    cutoff: datetime | None = None,
    symbol: str | None = None,
    *,
    end: datetime | None = None,
) -> bool:
    trade_conditions = ["account_id = ANY(%s)"]
    position_conditions = ["account_id = ANY(%s)"]
    trade_params: list[Any] = [account_ids]
    position_params: list[Any] = [account_ids]
    if cutoff is not None:
        trade_conditions.append("ts >= %s")
        trade_params.append(cutoff)
    if end is not None:
        trade_conditions.append("ts < %s")
        trade_params.append(end)
    if symbol:
        trade_conditions.append("symbol = %s")
        position_conditions.append("symbol = %s")
        trade_params.append(symbol)
        position_params.append(symbol)
    cur = store.conn.cursor()
    try:
        cur.execute(
            f"""
            SELECT EXISTS(
                SELECT 1 FROM paper_trades WHERE {' AND '.join(trade_conditions)}
            ) OR EXISTS(
                SELECT 1 FROM paper_positions WHERE {' AND '.join(position_conditions)}
            )
            """,
            tuple(trade_params + position_params),
        )
        row = cur.fetchone()
        return bool(row and row[0])
    finally:
        cur.close()


def multi_account_return_points(
    store: PaperStore,
    account_ids: list[str],
    starting_cash: float,
    limit: int,
    cutoff: datetime | None = None,
    market: str = "US",
    *,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    cur = store.conn.cursor()
    session_sql = return_snapshot_session_sql("s", market)
    try:
        seed_rows = []
        if cutoff:
            end_clause = " AND s.ts < %s" if end is not None else ""
            cur.execute(
                f"""
                SELECT DISTINCT ON (s.account_id) s.account_id, s.ts, s.cash, s.equity, s.position_value, s.unrealized_pnl, s.open_positions
                FROM paper_equity_snapshots s
                WHERE s.account_id = ANY(%s) AND s.ts < %s AND {session_sql}
                ORDER BY s.account_id, s.id DESC
                """,
                (account_ids, cutoff),
            )
            seed_rows = list(cur.fetchall())
            cur.execute(
                f"""
                SELECT s.account_id, s.ts, s.cash, s.equity, s.position_value, s.unrealized_pnl, s.open_positions
                FROM paper_equity_snapshots s
                WHERE s.account_id = ANY(%s) AND s.ts >= %s{end_clause} AND {session_sql}
                ORDER BY s.id ASC
                """,
                (account_ids, cutoff, *(([end] if end is not None else []))),
            )
        else:
            cur.execute(
                f"""
                SELECT s.account_id, s.ts, s.cash, s.equity, s.position_value, s.unrealized_pnl, s.open_positions
                FROM paper_equity_snapshots s
                WHERE s.account_id = ANY(%s) AND {session_sql}
                ORDER BY s.id DESC
                LIMIT %s
                """,
                (account_ids, max(1, min(limit * max(len(account_ids), 1), 3000))),
            )
        rows = list(cur.fetchall())
    finally:
        cur.close()

    if not cutoff:
        rows.reverse()
    latest: dict[str, dict[str, float]] = {}
    for row in seed_rows:
        latest[row[0]] = {
            "cash": float(row[2]),
            "equity": float(row[3]),
            "position_value": float(row[4]),
            "unrealized_pnl": float(row[5]),
            "open_positions": float(row[6]),
        }
    points = []
    for row in rows:
        account_id = row[0]
        latest[account_id] = {
            "cash": float(row[2]),
            "equity": float(row[3]),
            "position_value": float(row[4]),
            "unrealized_pnl": float(row[5]),
            "open_positions": float(row[6]),
        }
        if any(item not in latest for item in account_ids):
            continue
        totals = {
            "cash": sum(item["cash"] for item in latest.values()),
            "equity": sum(item["equity"] for item in latest.values()),
            "position_value": sum(item["position_value"] for item in latest.values()),
            "unrealized_pnl": sum(item["unrealized_pnl"] for item in latest.values()),
            "open_positions": int(sum(item["open_positions"] for item in latest.values())),
        }
        pnl = totals["equity"] - starting_cash
        points.append(
            {
                "time": row[1].isoformat(),
                **totals,
                "pnl": pnl,
                "return_pct": (pnl / starting_cash * 100) if starting_cash else 0,
            }
        )
    if cutoff:
        return points
    return points[-max(1, min(limit, 1000)) :]


def normalize_return_interval(interval: str) -> str:
    return "day" if interval in {"day", "daily", "1d"} else "minute"


def returns_minute_cutoff(reference: datetime | None = None, market: str = "US") -> datetime:
    if market.upper() == "KR":
        ref_kst = (reference or datetime.now(KST)).astimezone(KST)
        market_day = ref_kst.date()
        if ref_kst.weekday() >= 5 or (ref_kst.hour, ref_kst.minute) < (9, 0):
            market_day -= timedelta(days=1)
        while market_day.weekday() >= 5:
            market_day -= timedelta(days=1)
        return datetime(market_day.year, market_day.month, market_day.day, 9, 0, tzinfo=KST)
    ref_et = (reference or datetime.now(KST)).astimezone(ET)
    market_day = ref_et.date()
    if ref_et.weekday() >= 5 or (ref_et.hour, ref_et.minute) < (4, 0):
        market_day -= timedelta(days=1)
    while market_day.weekday() >= 5:
        market_day -= timedelta(days=1)
    return datetime(market_day.year, market_day.month, market_day.day, 4, 0, tzinfo=ET).astimezone(KST)


def returns_trade_date_bounds(trade_date: str | date, market: str) -> tuple[datetime, datetime]:
    """Return the selected market session bounds in KST for chart queries."""
    selected = normalize_trade_date(trade_date, market)
    zone = market_trade_zone(market)
    profile = profile_for(market)
    start = datetime(
        selected.year,
        selected.month,
        selected.day,
        profile.opening_hour,
        profile.opening_minute,
        tzinfo=zone,
    )
    end_hour, end_minute = (15, 30) if str(market).upper() == "KR" else (16, 0)
    end = datetime(selected.year, selected.month, selected.day, end_hour, end_minute, tzinfo=zone)
    return start.astimezone(KST), end.astimezone(KST)


def compact_return_points(
    points: list[dict[str, Any]],
    interval: str,
    market: str = "US",
    *,
    preserve_events: bool = False,
) -> list[dict[str, Any]]:
    mode = normalize_return_interval(interval)
    if preserve_events and mode == "minute":
        preserved: list[dict[str, Any]] = []
        strategy = next((row for row in ALL_STRATEGIES if row.market == market.upper()), None)
        for point in points:
            raw_time = point.get("time")
            if not raw_time:
                continue
            try:
                ts = datetime.fromisoformat(str(raw_time))
            except ValueError:
                continue
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=KST)
            if not paper_snapshot_allowed(ts, strategy):
                continue
            preserved.append({**point, "time": ts.astimezone(KST).isoformat()})
        preserved.sort(key=lambda point: str(point.get("time") or ""))
        return preserved[-10000:]
    buckets: dict[str, dict[str, Any]] = {}
    for point in points:
        raw_time = point.get("time")
        if not raw_time:
            continue
        try:
            ts = datetime.fromisoformat(str(raw_time))
        except ValueError:
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=KST)
        strategy = next((row for row in ALL_STRATEGIES if row.market == market.upper()), None)
        if not paper_snapshot_allowed(ts, strategy):
            continue
        ts = ts.astimezone(KST)
        bucket = ts.date().isoformat() if mode == "day" else ts.replace(second=0, microsecond=0).isoformat()
        buckets[bucket] = {**point, "time": bucket}

    compacted = [buckets[key] for key in sorted(buckets)]
    filtered = []
    last_signature = None
    for point in compacted:
        signature = (
            round(float(point.get("equity") or 0), 6),
            round(float(point.get("pnl") or 0), 6),
            round(float(point.get("return_pct") or 0), 6),
            round(float(point.get("cash") or 0), 6),
            round(float(point.get("position_value") or 0), 6),
            int(point.get("open_positions") or 0),
        )
        if signature == last_signature:
            continue
        filtered.append(point)
        last_signature = signature
    return filtered


def return_snapshot_session_sql(alias: str, market: str) -> str:
    if market.upper() == "KR":
        profile = profile_for("KR")
        start = f"{profile.opening_hour:02d}:{profile.opening_minute:02d}:00"
        zone, end = "Asia/Seoul", "15:30:00"
    else:
        profile = profile_for("US")
        start = f"{profile.opening_hour:02d}:{profile.opening_minute:02d}:00"
        zone, end = "America/New_York", "16:00:00"
    local_ts = f"({alias}.ts AT TIME ZONE '{zone}')"
    return (
        f"EXTRACT(ISODOW FROM {local_ts}) BETWEEN 1 AND 5 "
        f"AND {local_ts}::time >= TIME '{start}' "
        f"AND {local_ts}::time < TIME '{end}'"
    )


def paper_return_symbols(
    store: PaperStore,
    database_url: str,
    *,
    cutoff: datetime | None = None,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    cur = store.conn.cursor()
    try:
        if cutoff is None:
            cur.execute(
                """
                SELECT symbol, side, price, realized_pnl, notional, ts
                FROM paper_trades
                WHERE account_id = %s
                ORDER BY id DESC
                LIMIT 80
                """,
                (store.account_id,),
            )
        else:
            end_clause = " AND ts < %s" if end is not None else ""
            cur.execute(
                f"""
                SELECT symbol, side, price, realized_pnl, notional, ts
                FROM paper_trades
                WHERE account_id = %s AND ts >= %s{end_clause}
                ORDER BY id DESC
                """,
                (store.account_id, cutoff, *(([end] if end is not None else []))),
            )
        trades = cur.fetchall()
    finally:
        cur.close()

    session_symbols = {str(row[0]) for row in trades if row[0]}
    positions = [
        position
        for position in store.open_positions()
        if cutoff is None or str(position.get("symbol") or "") in session_symbols
    ]
    latest_by_symbol: dict[str, dict[str, Any]] = {}
    if positions:
        sink = PostgresSink(database_url)
        try:
            latest_by_symbol = {tick["symbol"]: tick for tick in sink.latest_ticks([position["symbol"] for position in positions])}
        finally:
            sink.close()

    summaries: dict[str, dict[str, Any]] = {}
    for position in positions:
        symbol = position["symbol"]
        tick = latest_by_symbol.get(symbol) or {}
        current = float(tick.get("price") or position["avg_entry"])
        entry = float(position["avg_entry"])
        qty = float(position["qty"])
        pnl = (current - entry) * qty
        summaries[symbol] = {
            "symbol": symbol,
            "open": True,
            "return_pct": ((current / entry) - 1) * 100 if entry else 0,
            "pnl": pnl,
            "current_price": current,
        }

    closed: dict[str, dict[str, Any]] = {}
    last_trade: dict[str, Any] = {}
    for row in trades:
        symbol = row[0]
        if symbol in summaries:
            continue
        if symbol not in last_trade:
            last_trade[symbol] = row
        if row[1] == "SELL":
            summary = closed.setdefault(symbol, {"pnl": 0.0, "basis": 0.0})
            summary["pnl"] += float(row[3] or 0)
            summary["basis"] += abs(float(row[4] or 0))

    for symbol, row in last_trade.items():
        if symbol in summaries:
            continue
        realized = closed.get(symbol, {"pnl": 0.0, "basis": 0.0})
        price = float(row[2])
        basis = realized["basis"]
        summaries[symbol] = {
            "symbol": symbol,
            "open": False,
            "return_pct": (realized["pnl"] / basis * 100) if basis else 0,
            "pnl": realized["pnl"],
            "current_price": price,
            "last_trade_time": row[5].isoformat(),
        }
    return sorted(summaries.values(), key=lambda row: (float(row.get("return_pct") or 0), row.get("symbol") or ""), reverse=True)


def symbol_return_points(
    store: PaperStore,
    database_url: str,
    symbol: str,
    limit: int,
    cutoff: datetime | None = None,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    position = next((row for row in store.open_positions() if row["symbol"] == symbol), None)
    if not position:
        return symbol_realized_return_points(store, symbol, limit, cutoff=cutoff, end=end)

    entry = float(position["avg_entry"])
    opened_at = datetime.fromisoformat(position["opened_at"])
    if opened_at.tzinfo is None:
        opened_at = opened_at.replace(tzinfo=KST)
    start_at = max(opened_at.astimezone(KST), cutoff) if cutoff else opened_at.astimezone(KST)
    sink = PostgresSink(database_url)
    cur = sink.conn.cursor()
    try:
        if cutoff:
            end_clause = " AND bucket < %s" if end is not None else ""
            cur.execute(
                f"""
                SELECT bucket, symbol, exchange, open, high, low, close, volume
                FROM bars_1m
                WHERE symbol = %s AND bucket >= %s{end_clause}
                ORDER BY bucket ASC
                """,
                (symbol.upper(), start_at, *(([end] if end is not None else []))),
            )
            bars = [bar_row(row) for row in cur.fetchall()]
        else:
            bars = sink.bars(symbol, limit=max(60, min(limit, 1000)))
    finally:
        cur.close()
        sink.close()

    points = []
    for bar in bars:
        try:
            ts = datetime.fromisoformat(str(bar["time"]))
        except ValueError:
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=KST)
        if ts.astimezone(KST) < start_at:
            continue
        price = float(bar["close"] if bar.get("close") is not None else bar["price"])
        pnl = (price - entry) * float(position["qty"])
        points.append(
            {
                "time": bar["time"],
                "equity": price,
                "pnl": pnl,
                "return_pct": ((price / entry) - 1) * 100 if entry else 0,
                "symbol": symbol,
            }
        )
    if not points:
        if end is not None:
            return []
        current = float(position.get("current_price") or position["avg_entry"])
        points.append(
            {
                "time": position["updated_at"],
                "equity": current,
                "pnl": (current - entry) * float(position["qty"]),
                "return_pct": ((current / entry) - 1) * 100 if entry else 0,
                "symbol": symbol,
            }
        )
    if cutoff:
        return points
    return points[-max(1, min(limit, 1000)) :]


def symbol_realized_return_points(
    store: PaperStore,
    symbol: str,
    limit: int,
    cutoff: datetime | None = None,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    cur = store.conn.cursor()
    try:
        where = ["account_id = %s", "symbol = %s", "side = 'SELL'"]
        params: list[Any] = [store.account_id, symbol]
        if cutoff is not None:
            where.append("ts >= %s")
            params.append(cutoff)
        if end is not None:
            where.append("ts < %s")
            params.append(end)
        params.append(max(1, min(limit, 1000)))
        cur.execute(
            f"""
            SELECT ts, realized_pnl, notional, price
            FROM paper_trades
            WHERE {' AND '.join(where)}
            ORDER BY id DESC
            LIMIT %s
            """,
            tuple(params),
        )
        rows = list(cur.fetchall())
    finally:
        cur.close()
    rows.reverse()
    points = []
    cumulative = 0.0
    basis = 0.0
    for row in rows:
        realized = float(row[1] or 0)
        notional = abs(float(row[2] or 0))
        cumulative += realized
        basis += notional
        points.append(
            {
                "time": row[0].isoformat(),
                "equity": float(row[3]),
                "pnl": cumulative,
                "return_pct": (cumulative / basis * 100) if basis else 0,
                "symbol": symbol,
            }
        )
    return points


def recommendations_payload(state: DashboardState, symbols_value: str, market: str = "US") -> dict[str, Any]:
    candidates = []
    errors = []
    window_minutes = 60
    universe_source = "request"
    items = [part.strip() for part in symbols_value.split(",") if part.strip()]
    user_requested_symbols = bool(items)
    names_by_symbol: dict[str, str] = {}
    market = market.upper()
    if market not in {"US", "KR"}:
        raise ValueError("market must be US or KR")
    if not items:
        try:
            if market == "KR":
                korea_rows = fetch_korea_top_gainers(limit=30)
                existing = {row["symbol"] for row in korea_rows}
                korea_rows += [dict(row) for row in KOREA_FIXED_TARGETS if row["symbol"] not in existing]
                items = [f"{row['symbol']}:{row['exchange']}" for row in korea_rows]
                names_by_symbol = {row["symbol"]: row.get("name") or "" for row in korea_rows}
                universe_source = "Naver KOSPI/KOSDAQ 상승률 상위 30"
            else:
                sp500_rows = fetch_sp500_constituents()
                top_symbols = unique_symbols(
                    [row["symbol"] for row in sp500_rows]
                    + list(FORCED_US_TARGET_SYMBOLS)
                    + list(US_WATCH_ONLY_SYMBOLS)
                )
                items = [f"{symbol}:YAHOO" for symbol in top_symbols]
                names_by_symbol = {row["symbol"]: row.get("name") or "" for row in sp500_rows}
                names_by_symbol.update(
                    {symbol: str(details["name"]) for symbol, details in US_SINGLE_STOCK_ETF_DETAILS.items()}
                )
                names_by_symbol["SNDQ"] = "Tradr 2X Short SNDK Daily ETF"
                universe_source = (
                    f"State Street SPY 일일 보유내역 · S&P 500 {len(sp500_rows)}개"
                    f" + 지수·섹터 ETF 5개 + 단일종목 ETF {len(US_SINGLE_STOCK_ETF_SYMBOLS)}개 + SNDQ 관찰"
                )
        except Exception as exc:
            errors.append({"symbol": "KOREA_TOP_GAINERS30" if market == "KR" else "SP500", "exchange": market, "error": str(exc)})
            if not state.database_url:
                raise ValueError("DATABASE_URL is not configured")
            sink = PostgresSink(state.database_url)
            try:
                fallback_rows = market_tick_rows(sink.latest_ticks(None), market)
                if market == "KR":
                    fallback_rows = enrich_korean_tick_names(fallback_rows)
                    existing = {str(row["symbol"]).upper() for row in fallback_rows}
                    fallback_rows += [dict(row) for row in KOREA_FIXED_TARGETS if row["symbol"] not in existing]
                    names_by_symbol = {row["symbol"]: row.get("name") or "" for row in fallback_rows}
                items = [f"{row['symbol']}:{row.get('exchange') or 'YAHOO'}" for row in fallback_rows]
                universe_source = f"PostgreSQL {market} fallback"
            finally:
                sink.close()
    database_only_scan = market == "US" and not user_requested_symbols and universe_source.startswith("State Street")
    scan_sink = None
    if database_only_scan and state.database_url:
        try:
            scan_sink = PostgresSink(state.database_url)
        except Exception as exc:
            errors.append({"symbol": "SP500", "exchange": "US", "error": f"database scan unavailable: {exc}"})
    try:
        for item in items:
            symbol, exchange = parse_symbol_item(item)
            try:
                if database_only_scan:
                    if scan_sink is None:
                        continue
                    points = scan_sink.bars(symbol, limit=480)
                    if not points:
                        continue
                    chart = {"provider": "PostgreSQL realtime bars_1m", "points": points}
                else:
                    chart = minute_chart_payload(state, symbol, exchange, interval=1, range_days=7)
                window_points = recent_points(chart.get("points", []), minutes=window_minutes)
                metrics = score_points(window_points)
                etf_details = US_SINGLE_STOCK_ETF_DETAILS.get(symbol, {})
                candidates.append(
                    {
                        "symbol": symbol,
                        "name": names_by_symbol.get(symbol) or "",
                        "exchange": exchange,
                        "provider": chart.get("provider"),
                        "points": len(window_points),
                        "watch_only": symbol in US_WATCH_ONLY_SYMBOLS,
                        "instrument_type": "single_stock_etf" if etf_details else "stock_or_market_etf",
                        "underlying": etf_details.get("underlying"),
                        "direction": etf_details.get("direction"),
                        "daily_target": etf_details.get("daily_target"),
                        **metrics,
                    }
                )
            except Exception as exc:
                errors.append({"symbol": symbol, "exchange": exchange, "error": str(exc)})
    finally:
        if scan_sink is not None:
            scan_sink.close()

    ranked = sorted(candidates, key=recommendation_sort_key, reverse=True)
    trade_ranked = [row for row in ranked if not row.get("watch_only")]
    return {
        "time": now_kst(),
        "market": market,
        "strategy": "korea-top-gainers30-60m-realtime" if market == "KR" else "sp500-60m-realtime",
        "universe_source": universe_source,
        "window_minutes": window_minutes,
        "top": trade_ranked[0] if trade_ranked else None,
        "candidates": ranked,
        "errors": errors,
    }


def is_korea_market_symbol(symbol: str) -> bool:
    return str(symbol or "").strip().upper().endswith((".KS", ".KQ"))


def market_tick_rows(rows: list[dict[str, Any]], market: str) -> list[dict[str, Any]]:
    market = market.upper()
    if market not in {"US", "KR"}:
        raise ValueError("market must be US or KR")
    korea_market = market == "KR"
    return [row for row in rows if is_korea_market_symbol(str(row.get("symbol") or "")) == korea_market]


def custom_symbols_payload() -> dict[str, Any]:
    sp500_rows = fetch_sp500_constituents()
    custom_details = ensure_custom_symbol_names()
    custom_symbols = [row["symbol"] for row in custom_details]
    target_symbols = unique_symbols(
        [row["symbol"] for row in sp500_rows]
        + list(FORCED_US_TARGET_SYMBOLS)
        + list(US_WATCH_ONLY_SYMBOLS)
    )
    return {
        "time": now_kst(),
        "universe": "S&P 500",
        "top_limit": len(sp500_rows),
        "top_symbols": sp500_rows,
        "semiconductor_limit": 0,
        "semiconductor_symbols": [],
        "custom_symbols": custom_symbols,
        "custom_details": custom_details,
        "symbols": target_symbols,
        "count": len(target_symbols),
    }


def add_custom_symbol(body: dict[str, Any]) -> dict[str, Any]:
    symbol = normalize_user_symbol(str(body.get("symbol", "")))
    if not symbol:
        raise ValueError("symbol is required")
    if not is_valid_user_symbol(symbol):
        raise ValueError("symbol must contain only letters, numbers, dot, or hyphen")
    provider = YahooQuoteProvider(timeout=10)
    ticks = provider.fetch([symbol])
    if not ticks:
        raise ValueError(f"No Yahoo quote found for {symbol}")
    details = read_custom_symbol_details()
    detail_by_symbol = {row["symbol"]: row for row in details}
    name = str(body.get("name") or "").strip() or fetch_symbol_name(symbol)
    detail_by_symbol[symbol] = {"symbol": symbol, "name": name, "added_at": now_kst_iso(), "expires_at": custom_symbol_expiry()}
    saved_details = write_custom_symbol_details(list(detail_by_symbol.values()))
    saved = [row["symbol"] for row in saved_details]
    return {
        "time": now_kst(),
        "symbol": symbol,
        "name": name,
        "custom_symbols": saved,
        "custom_details": saved_details,
        "quote": {
            "price": float(ticks[0].price),
            "volume": float(ticks[0].volume) if ticks[0].volume is not None else None,
            "session": ticks[0].raw.get("session"),
        },
    }


def delete_custom_symbol(symbol_value: str) -> dict[str, Any]:
    symbol = normalize_user_symbol(symbol_value)
    if not symbol:
        raise ValueError("symbol is required")
    saved_details = write_custom_symbol_details([item for item in read_custom_symbol_details() if item["symbol"] != symbol])
    return {"time": now_kst(), "symbol": symbol, "custom_symbols": [row["symbol"] for row in saved_details], "custom_details": saved_details}


def ensure_custom_symbol_names() -> list[dict[str, str]]:
    details = read_custom_symbol_details()
    changed = False
    for row in details:
        if not row.get("name"):
            row["name"] = fetch_symbol_name(row["symbol"])
            changed = changed or bool(row["name"])
    if changed:
        details = write_custom_symbol_details(details)
    return details


def is_valid_user_symbol(symbol: str) -> bool:
    return bool(re.fullmatch(r"[A-Z0-9][A-Z0-9.\-]{0,14}", symbol))


def recommendation_sort_key(row: dict[str, Any]) -> tuple[float, float, float, float]:
    # Keep technical rebounds visible in the ranked recommendations even when
    # their 60-minute trend is still negative; the live engine applies the
    # stricter confirmation filters before entering.
    trend = float(row.get("trend_60m") or -999)
    momentum = float(row.get("momentum_15m") or -999)
    volume = float(row.get("volume_spike") or 0)
    rebound_edge = 0.75 if row.get("technical_rebound") else 0.0
    quality = trend * 0.45 + momentum * 0.40 + volume * 0.15 + rebound_edge
    return quality, trend, momentum, float(row.get("score") or -999)


def parse_symbol_item(item: str) -> tuple[str, str]:
    if ":" in item:
        symbol, exchange = item.split(":", 1)
        return symbol.strip().upper(), exchange.strip().upper()
    return item.strip().upper(), "NAS"


def recent_points(points: list[dict[str, Any]], minutes: int) -> list[dict[str, Any]]:
    cutoff = datetime.now(KST) - timedelta(minutes=minutes)
    recent = []
    for point in points:
        raw_time = point.get("time")
        if not raw_time:
            continue
        try:
            ts = datetime.fromisoformat(str(raw_time))
        except ValueError:
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=KST)
        if ts.astimezone(KST) >= cutoff:
            recent.append(point)
    return recent


def _legacy_score_points(points: list[dict[str, Any]]) -> dict[str, Any]:
    tradable_points = [
        point
        for point in points
        if point.get("price") is not None
    ]
    prices = [float(point["price"]) for point in tradable_points]
    if len(prices) < 8:
        return {
            "score": -999.0,
            "signal": "DATA",
            "last": prices[-1] if prices else None,
            "trend_60m": None,
            "momentum_15m": None,
            "volatility_60m": None,
            "range_60m": None,
            "reason": "최근 1시간 분봉 데이터가 부족합니다.",
        }

    last = prices[-1]
    trend_60 = (last / prices[0]) - 1 if prices[0] > 0 else 0.0
    momentum_lookback = min(15, len(prices) - 1)
    momentum_15 = pct_change(prices, momentum_lookback)
    recent = prices
    returns = [(recent[i] / recent[i - 1]) - 1 for i in range(1, len(recent)) if recent[i - 1] > 0]
    volatility = statistics.stdev(returns) * 100 if len(returns) > 2 else 0.0
    range_pct = ((max(recent) / min(recent)) - 1) * 100 if min(recent) > 0 else 0.0
    short_len = min(5, len(prices))
    long_len = min(20, len(prices))
    sma_short = sum(prices[-short_len:]) / short_len
    sma_long = sum(prices[-long_len:]) / long_len
    rising = last >= sma_short >= sma_long and trend_60 > 0 and momentum_15 > 0

    score = (
        trend_60 * 100 * 4.0
        + momentum_15 * 100 * 5.0
        + volatility * 1.2
        + range_pct * 0.8
    )
    if not rising:
        score -= 20 + abs(min(trend_60, 0)) * 100

    signal = "WATCH"
    if rising and score >= 18:
        signal = "HOT"
    elif rising and score >= 8:
        signal = "UP"
    elif not rising:
        signal = "WAIT"

    reason_parts = []
    reason_parts.append("상승 정렬" if last >= sma_short >= sma_long else "이평 정렬 약함")
    reason_parts.append(f"60분 {trend_60 * 100:.2f}%")
    reason_parts.append(f"15분 {momentum_15 * 100:.2f}%")
    reason_parts.append(f"변동 {volatility:.2f}%")
    return {
        "score": round(score, 2),
        "signal": signal,
        "last": round(last, 4),
        "trend_60m": round(trend_60 * 100, 3),
        "momentum_15m": round(momentum_15 * 100, 3),
        "volatility_60m": round(volatility, 3),
        "range_60m": round(range_pct, 3),
        "reason": " · ".join(reason_parts),
    }


def score_points(points: list[dict[str, Any]]) -> dict[str, Any]:
    """Use the same candidate scoring as the live paper engine/UI."""
    return paper_score_points(points)


def pct_change(prices: list[float], lookback: int) -> float:
    if len(prices) <= lookback or prices[-lookback] <= 0:
        return 0.0
    return (prices[-1] / prices[-lookback]) - 1


INDEX_HTML = r"""<!doctype html>
<html lang="ko">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Lidy Trade</title>
  <link rel="stylesheet" href="/static/style.css">

</head>
<body>
  <header>
    <div>
      <h1>Lidy Trade</h1>
    </div>
    <nav class="top-tabs">
      <button class="top-tab active" data-main-tab="portal" data-mobile-label="홈">Main</button>
      <button class="top-tab" data-main-tab="trading-us" data-mobile-label="미장">미국 거래</button>
      <button class="top-tab live-tab" data-main-tab="live-us" data-page-tab="page.live_us" data-mobile-label="실거래">미국 실거래</button>
      <button class="top-tab live-tab" data-main-tab="live-kr" data-page-tab="page.live_kr" data-mobile-label="국내 실거래">국내 실거래</button>
      <button class="top-tab" data-main-tab="trading-kr" data-mobile-label="한국">한국 거래</button>
      <button class="top-tab" data-main-tab="kis" data-page-tab="page.kis_domestic" data-mobile-label="국내">KIS 국내 API</button>
      <button class="top-tab" data-main-tab="kis-us" data-page-tab="page.kis_overseas" data-mobile-label="미국">KIS 미국 API</button>
      <button class="top-tab" data-main-tab="account" data-mobile-label="계좌">계좌정보</button>
      <button class="top-tab" data-main-tab="admin" data-admin-only data-mobile-label="관리">권한관리</button>
    </nav>
    <div class="actions">
      <span id="authUser" class="muted">Guest</span>
      <div id="monitorBadge" class="monitor"><span class="dot"></span><span id="monitorText">Idle</span></div>
      <button id="logoutButton">Logout</button>
    </div>
  </header>
  <div id="authGate" class="auth-gate">
    <form id="authForm" class="auth-card">
      <h2 id="authTitle">로그인</h2>
      <input id="authUsername" autocomplete="username" placeholder="아이디">
      <input id="authPassword" autocomplete="current-password" type="password" placeholder="비밀번호">
      <label class="switch"><input id="authRemember" type="checkbox" checked> 로그인 저장</label>
      <button id="authSubmit" class="primary" type="submit">로그인</button>
      <button id="authMode" type="button">회원가입</button>
      <span id="authState" class="muted">Ready</span>
    </form>
  </div>
  <div id="loadingModal" class="loading-modal" hidden aria-hidden="true" aria-live="polite">
    <div class="loading-card" role="status">
      <div class="loading-hourglass" aria-hidden="true">⌛</div>
      <strong id="loadingModalTitle">조회 중입니다</strong>
      <span id="loadingModalDetail">잠시만 기다려 주세요.</span>
    </div>
  </div>
  <main>
    <!-- Shared floating layer for position/trade detail previews.  Keep this
         outside temporarily hidden realtime sections so it remains visible
         when the trading dashboard intentionally hides those panels. -->
    <div id="quoteTooltip" class="quote-tooltip" aria-live="polite"></div>
    <section class="span-2" data-tab-panel="portal" data-page-permission="page.portal">
      <div class="section-head">
        <h2>Main 포탈</h2>
        <span id="portalState" class="muted">Loading</span>
      </div>
      <div class="content">
        <div class="paper-grid">
          <div class="paper-card"><span>유저수</span><strong id="portalUsers">-</strong></div>
          <div class="paper-card"><span>계좌수</span><strong id="portalAccounts">-</strong></div>
          <div class="paper-card"><span>전체 수익률</span><strong id="portalReturn">-</strong></div>
          <div class="paper-card"><span>전체 손익</span><strong id="portalPnl">-</strong></div>
        </div>
        <div class="system-status-head">
          <strong>시스템 기동 상태</strong>
          <span id="systemStatusUpdated" class="muted">확인 중</span>
        </div>
        <div id="systemStatusGrid" class="system-status-grid"></div>
        <div id="portalStrategies" class="portal-strategy-grid"></div>
      </div>
    </section>

    <section class="span-2" data-tab-panel="account" data-page-permission="page.account">
      <div class="section-head">
        <h2>계좌정보</h2>
        <div class="actions"><span id="accountInfoState" class="muted">Read only</span><button id="accountInfoRefresh" class="primary">계좌 새로고침</button></div>
      </div>
      <div class="content">
        <div class="paper-grid">
          <div class="paper-card"><span>회원</span><strong id="accountUser">-</strong></div>
          <div class="paper-card"><span>권한</span><strong id="accountRole">-</strong></div>
          <div class="paper-card"><span>모의계좌</span><strong id="accountPaperCount">-</strong></div>
          <div class="paper-card"><span>실계좌 연결</span><strong id="accountLiveCount">-</strong></div>
        </div>
        <div id="accountInfoList" class="account-balance-groups"></div>
        <div class="content kis-form account-password-panel">
          <div class="section-head"><h3>비밀번호 변경</h3><span id="accountPasswordState" class="muted">현재 비밀번호 확인 필요</span></div>
          <form id="accountPasswordForm" class="grid">
            <label>현재 비밀번호<input id="accountCurrentPassword" type="password" autocomplete="current-password" required></label>
            <label>새 비밀번호<input id="accountNewPassword" type="password" autocomplete="new-password" minlength="8" required></label>
            <label>새 비밀번호 확인<input id="accountNewPasswordConfirm" type="password" autocomplete="new-password" minlength="8" required></label>
            <div class="actions"><button type="submit" class="primary">비밀번호 변경</button></div>
          </form>
        </div>
      </div>
    </section>

    <section class="span-2 live-us-panel" data-tab-panel="live-us" data-page-permission="page.live_us">
      <div class="live-warning">
        <div><strong>키움 미국 실거래</strong><small>실계좌 전용 · 모의투자와 완전히 분리</small></div>
        <div class="actions"><span id="liveUsLockBadge" class="runtime-badge stopped">주문 잠금</span><button id="liveUsRefresh" class="primary">계좌 새로고침</button></div>
      </div>
      <div class="content">
        <p class="scan-note">계좌·보유·미체결·당일 체결은 키움 실계좌에서 직접 읽습니다. 이 화면은 거래 판단에 필요한 USD 평가자산·USD 주문가능·보유평가·손익·일일 한도만 표시합니다. 주문 직전에는 종목별 주문가능수량을 다시 확인합니다.</p>
        <div class="paper-grid">
          <div class="paper-card"><span>실계좌</span><strong id="liveUsAccount">-</strong></div>
          <div class="paper-card" title="키움이 USD로 반환한 해외계좌 평가자산입니다."><span>달러 평가자산</span><strong id="liveUsEquity">-</strong></div>
          <div class="paper-card" title="키움이 USD로 반환한 신규 해외주문 가능금액입니다."><span>USD 주문가능</span><strong id="liveUsCash">-</strong></div>
          <div class="paper-card"><span>보유평가</span><strong id="liveUsPositionValue">-</strong></div>
          <div class="paper-card"><span>평가손익</span><strong id="liveUsUnrealized">-</strong></div>
          <div class="paper-card"><span>금일 매수한도</span><strong id="liveUsDailyLimit">-</strong></div>
        </div>
        <div id="liveUsLimitSummary" class="status-row kis-status-compact"></div>
      </div>
    </section>

    <section class="span-2" data-tab-panel="live-us" data-page-permission="page.live_us">
      <div class="section-head"><h2>실계좌 보유종목</h2><span id="liveUsPositionState" class="muted">-</span></div>
      <div class="content"><div class="table-scroll"><table><thead><tr><th>티커</th><th>종목명</th><th>수량</th><th>평균단가</th><th>현재가</th><th>평가금액</th><th>평가손익</th><th>수익률</th></tr></thead><tbody id="liveUsPositionRows"></tbody></table></div></div>
    </section>

    <section class="span-2" data-tab-panel="live-us" data-page-permission="page.live_us">
      <div class="section-head"><h2>미체결 주문</h2><span id="liveUsOpenOrderState" class="muted">-</span></div>
      <div class="content"><div class="table-scroll"><table><thead><tr><th>주문번호</th><th>구분</th><th>티커</th><th>수량</th><th>체결</th><th>잔량</th><th>가격</th><th>시간</th></tr></thead><tbody id="liveUsOpenOrderRows"></tbody></table></div></div>
    </section>

    <section class="span-2" data-tab-panel="live-us" data-page-permission="page.live_us">
      <div class="section-head"><h2>실계좌 체결</h2><div class="actions"><label class="trade-date-control">거래일 <input id="liveUsTradeDate" type="date"></label><span id="liveUsTradeState" class="muted">-</span></div></div>
      <div class="content"><div class="table-scroll"><table><thead><tr><th>시간</th><th>구분</th><th>티커</th><th>종목명</th><th>수량</th><th>체결가</th><th>매수가</th><th>실현손익</th></tr></thead><tbody id="liveUsTradeRows"></tbody></table></div></div>
    </section>

    <section class="span-2" data-tab-panel="live-us" data-page-permission="page.live_us">
      <div class="section-head"><h2>실거래 주문 감사기록</h2><span id="liveUsAuditState" class="muted">로컬 원장</span></div>
      <div class="content"><div class="table-scroll"><table><thead><tr><th>시간</th><th>상태</th><th>동작</th><th>구분</th><th>티커</th><th>수량</th><th>기준가</th><th>금액</th><th>주문번호</th><th>오류</th></tr></thead><tbody id="liveUsAuditRows"></tbody></table></div></div>
    </section>

    <section class="span-2 live-us-panel" data-tab-panel="live-kr" data-page-permission="page.live_kr">
      <div class="live-warning">
        <div><strong>키움 국내 실계좌</strong><small>계좌정보·거래내역 조회 전용 · 모의투자와 분리</small></div>
        <div class="actions"><span id="liveKrState" class="runtime-badge stopped">조회 전</span><button id="liveKrRefresh" class="primary">계좌 새로고침</button></div>
      </div>
      <div class="content">
        <p class="scan-note">키움 원장 기준으로 표시합니다. 예수금은 결제 전 잔액, D+2 예수금은 결제 후 예상액, 주문가능금액은 지금 즉시 신규 주문에 쓸 수 있는 금액이라 서로 다를 수 있습니다.</p>
        <div class="paper-grid">
          <div class="paper-card"><span>실계좌</span><strong id="liveKrAccount">-</strong></div>
          <div class="paper-card" title="키움 kt00018의 추정 예탁자산"><span>평가자산</span><strong id="liveKrEquity">-</strong></div>
          <div class="paper-card" title="키움 kt00001 ord_alow_amt: 지금 즉시 신규 현금주문에 쓸 수 있는 금액"><span>주문가능</span><strong id="liveKrCash">-</strong></div>
          <div class="paper-card" title="키움 kt00001 entr: 결제 전 예수금"><span>예수금</span><strong id="liveKrDeposit">-</strong></div>
          <div class="paper-card" title="키움 kt00001 d2_entra: D+2 결제 후 예상 예수금"><span>D+2 예수금</span><strong id="liveKrSettledCash">-</strong></div>
          <div class="paper-card" title="키움 kt00018 tot_evlt_amt: 현재 보유종목 평가금액"><span>보유평가</span><strong id="liveKrPositionValue">-</strong></div>
          <div class="paper-card" title="D+2 예상예수금과 즉시 주문가능금액의 차이"><span>주문제한·정산차이</span><strong id="liveKrOrderableGap">-</strong></div>
          <div class="paper-card"><span>평가손익</span><strong id="liveKrUnrealized">-</strong></div>
          <div class="paper-card"><span>실현손익</span><strong id="liveKrRealized">-</strong></div>
        </div>
      </div>
    </section>
    <section class="span-2" data-tab-panel="live-kr" data-page-permission="page.live_kr">
      <div class="section-head"><h2>실계좌 보유종목</h2><span id="liveKrPositionState" class="muted">-</span></div>
      <div class="content"><div class="table-scroll"><table><thead><tr><th>종목코드</th><th>종목명</th><th>수량</th><th>평균단가</th><th>현재가</th><th>평가금액</th><th>평가손익</th><th>수익률</th></tr></thead><tbody id="liveKrPositionRows"></tbody></table></div></div>
    </section>
    <section class="span-2" data-tab-panel="live-kr" data-page-permission="page.live_kr">
      <div class="section-head"><h2>실계좌 거래내역</h2><div class="actions"><label class="trade-date-control">거래일 <input id="liveKrTradeDate" type="date"></label><span id="liveKrTradeState" class="muted">-</span></div></div>
      <div class="content"><div class="table-scroll"><table><thead><tr><th>시간</th><th>구분</th><th>종목코드</th><th>종목명</th><th>수량</th><th>체결가</th><th>매수가</th><th>실현손익</th><th>주문번호</th><th>상태</th></tr></thead><tbody id="liveKrTradeRows"></tbody></table></div></div>
    </section>

    <section class="span-2" data-tab-panel="kis-us" data-page-permission="page.kis_overseas">
      <div class="section-head"><h2>KIS 미국 API</h2><div class="actions"><span id="kisUsState" class="muted">Loading</span><button id="kisUsRefresh" class="primary">Refresh</button></div></div>
      <div class="content"><div id="kisUsStatusGrid" class="status-row"></div></div>
    </section>
    <section data-tab-panel="kis-us" data-page-permission="page.kis_overseas">
      <div class="section-head"><h2>현재가 · 분봉</h2><span id="kisUsQuoteState" class="muted">Ready</span></div>
      <div class="content kis-form"><div class="grid"><label>티커<input id="kisUsSymbol" value="AAPL"></label><label>시세 거래소<select id="kisUsQuoteExchange"><option>NAS</option><option>NYS</option><option>AMS</option></select></label></div><div class="actions"><button id="kisUsLoadQuote" class="primary">현재가</button><button id="kisUsLoadChart">분봉</button></div><div id="kisUsQuoteSummary" class="status-row kis-status-compact"></div><div class="table-scroll kis-chart-table"><table><thead><tr><th>시간</th><th>가격</th><th>거래량</th></tr></thead><tbody id="kisUsChartRows"></tbody></table></div></div>
    </section>
    <section data-tab-panel="kis-us" data-page-permission="page.kis_overseas">
      <div class="section-head"><h2>잔고 · 매수가능</h2><span id="kisUsBalanceState" class="muted">Ready</span></div>
      <div class="content kis-form"><div class="grid"><label>주문 거래소<select id="kisUsOrderExchange"><option>NASD</option><option>NYSE</option><option>AMEX</option></select></label><label>주문가격<input id="kisUsBuyablePrice" type="number" value="200" min="0" step="0.01"></label></div><div class="actions"><button id="kisUsLoadBalance" class="primary">잔고</button><button id="kisUsLoadBuyable">매수가능</button></div><div id="kisUsBalanceSummary" class="status-row kis-status-compact"></div><div class="table-scroll kis-balance-table"><table><thead><tr><th>종목</th><th>종목명</th><th>수량</th><th>평균단가</th><th>현재가</th></tr></thead><tbody id="kisUsBalanceRows"></tbody></table></div></div>
    </section>
    <section data-tab-panel="kis-us" data-page-permission="page.kis_overseas">
      <div class="section-head"><h2>해외주식 주문</h2><span id="kisUsOrderState" class="muted">Dry-run</span></div>
      <div class="content kis-form"><div class="grid"><label>전략<input id="kisUsStrategy" list="kisStrategyOptions" value="manual-ui" maxlength="64"></label><label>구분<select id="kisUsSide"><option value="buy">매수</option><option value="sell">매도</option></select></label><label>수량<input id="kisUsQty" type="number" min="1" step="1" value="1"></label><label>가격<input id="kisUsPrice" type="number" min="0" step="0.01" value="200"></label><label>주문구분<input id="kisUsOrderType" value="00"></label></div><label class="switch kis-execute"><input id="kisUsExecute" type="checkbox"> KIS API로 실제 요청 전송</label><button id="kisUsSubmitOrder" class="primary" data-action-permission="action.order">주문 검증</button></div>
    </section>
    <section data-tab-panel="kis-us" data-page-permission="page.kis_overseas">
      <div class="section-head"><h2>정정 · 취소</h2><span id="kisUsCancelState" class="muted">Dry-run</span></div>
      <div class="content kis-form"><div class="grid"><label>주문번호<input id="kisUsOrderNo"></label><label>수량<input id="kisUsCancelQty" type="number" min="1" step="1" value="1"></label><label>정정가격<input id="kisUsCancelPrice" type="number" min="0" step="0.01" value="0"></label><label>처리<select id="kisUsCancelMode"><option value="cancel">취소</option><option value="revise">정정</option></select></label></div><label class="switch kis-execute"><input id="kisUsCancelExecute" type="checkbox"> KIS API로 실제 요청 전송</label><button id="kisUsSubmitCancel" class="danger" data-action-permission="action.order">정정·취소 검증</button></div>
    </section>
    <section class="span-2" data-tab-panel="kis-us" data-page-permission="page.kis_overseas">
      <div class="section-head"><h2>주문 · 체결내역</h2><div class="actions"><label class="trade-date-control">거래일 <input id="kisUsTradeDate" type="date"></label><button id="kisUsLoadExecutions" class="primary">조회</button><span id="kisUsTradeDateState" class="muted"></span></div></div><div class="content"><div class="table-scroll kis-ledger-table"><table><thead><tr><th>시간</th><th>상태</th><th>구분</th><th>종목</th><th>수량</th><th>가격</th><th>주문번호</th></tr></thead><tbody id="kisUsExecutionRows"></tbody></table></div></div>
    </section>
    <section class="span-2" data-tab-panel="kis-us" data-page-permission="page.kis_overseas">
      <div class="section-head"><h2>전략별 실계좌 손익</h2><div class="actions"><span id="kisUsStrategyLedgerState" class="muted">조회 전</span><button id="kisUsReconcile" data-action-permission="action.order">KIS 체결 대사</button><button id="kisUsLoadStrategyLedger" class="primary">전략 원장</button></div></div>
      <div class="content"><p class="scan-note">증권사 통합 평균단가와 별개로 주문 전략별 체결·원가·수수료를 계산합니다. 추정 수수료가 남아 있으면 실제 정산 수수료로 보정하세요.</p><div class="table-scroll"><table><thead><tr><th>전략</th><th>통화</th><th>실현손익</th><th>평가손익</th><th>총손익</th><th>수수료</th><th>세금</th><th>체결</th><th>비용상태</th></tr></thead><tbody id="kisUsStrategyRows"></tbody></table></div><div class="table-scroll"><table><thead><tr><th>전략</th><th>종목</th><th>거래소</th><th>수량</th><th>전략 평균원가</th><th>현재가</th><th>평가손익</th><th>원가총액</th></tr></thead><tbody id="kisUsStrategyPositionRows"></tbody></table></div><details class="status-panel"><summary>실제 수수료·세금 보정</summary><div class="content kis-form"><div class="grid"><label>주문번호<input id="kisUsFeeOrderNo"></label><label>수수료(USD)<input id="kisUsActualFee" type="number" min="0" step="0.000001" value="0"></label><label>세금(USD)<input id="kisUsActualTax" type="number" min="0" step="0.000001" value="0"></label></div><button id="kisUsAdjustFees" data-action-permission="action.order">실제 비용 반영</button></div></details></div>
    </section>
    <section class="span-2" data-tab-panel="kis-us" data-page-permission="page.kis_overseas"><div class="section-head"><h2>KIS 미국 응답</h2><span id="kisUsResultState" class="muted">Ready</span></div><div class="content"><pre id="kisUsOutput">{}</pre></div></section>

    <section class="span-2" data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head">
        <h2>KIS 국내 API 운영 상태</h2>
        <div class="actions"><span id="kisApiState" class="muted">Loading</span><button id="kisRefreshAll" class="primary">Refresh</button></div>
      </div>
      <div class="content">
        <div id="kisStatusGrid" class="status-row"></div>
      </div>
    </section>

    <section data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head"><h2>현재가 · 당일 분봉</h2><span id="kisQuoteState" class="muted">Ready</span></div>
      <div class="content kis-form">
        <label>종목코드<input id="kisQuoteSymbol" value="005930" maxlength="9"></label>
        <label>시장<select id="kisMarketDivision"><option value="J">KRX</option><option value="NX">NXT</option><option value="UN">통합</option></select></label>
        <div class="actions"><button id="kisLoadQuote" class="primary">현재가</button><button id="kisLoadChart">당일 분봉</button></div>
        <div id="kisQuoteSummary" class="status-row kis-status-compact"></div>
        <div class="table-scroll kis-chart-table"><table><thead><tr><th>시간</th><th>시가</th><th>고가</th><th>저가</th><th>종가</th><th>거래량</th></tr></thead><tbody id="kisChartRows"></tbody></table></div>
      </div>
    </section>

    <section data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head"><h2>잔고 · 매수가능</h2><span id="kisBalanceState" class="muted">Ready</span></div>
      <div class="content kis-form">
        <div class="actions"><button id="kisLoadBalance" class="primary">잔고 조회</button><button id="kisLoadBuyable">매수가능 조회</button></div>
        <div class="grid">
          <label>종목코드<input id="kisBuyableSymbol" value="005930"></label>
          <label>주문가격<input id="kisBuyablePrice" type="number" min="0" step="1" value="87000"></label>
        </div>
        <div id="kisBalanceSummary" class="status-row kis-status-compact"></div>
        <div class="table-scroll kis-balance-table"><table><thead><tr><th>종목</th><th>종목명</th><th>수량</th><th>평균단가</th><th>현재가</th><th>손익</th></tr></thead><tbody id="kisBalanceRows"></tbody></table></div>
      </div>
    </section>

    <section data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head"><h2>현금 주문</h2><span id="kisOrderState" class="muted">Dry-run</span></div>
      <div class="content kis-form">
        <div class="grid">
          <label>매수/매도<select id="kisOrderSide"><option value="buy">매수</option><option value="sell">매도</option></select></label>
          <label>전략<input id="kisOrderStrategy" list="kisStrategyOptions" value="manual-ui" maxlength="64"></label>
          <label>종목코드<input id="kisOrderSymbol" value="005930"></label>
          <label>수량<input id="kisOrderQty" type="number" min="1" step="1" value="1"></label>
          <label>가격<input id="kisOrderPrice" type="number" min="0" step="1" value="87000"></label>
          <label>주문구분<input id="kisOrderType" value="00"></label>
          <label>거래소<select id="kisOrderExchange"><option>KRX</option><option>NXT</option><option>SOR</option></select></label>
        </div>
        <label class="switch kis-execute"><input id="kisOrderExecute" type="checkbox"> KIS API로 실제 요청 전송</label>
        <button id="kisSubmitOrder" class="primary" data-action-permission="action.order">주문 검증</button>
      </div>
    </section>

    <section data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head"><h2>정정 · 취소</h2><span id="kisCancelState" class="muted">Dry-run</span></div>
      <div class="content kis-form">
        <div class="grid">
          <label>주문번호<input id="kisCancelOrderNo"></label>
          <label>조직번호<input id="kisCancelOrgNo"></label>
          <label>수량<input id="kisCancelQty" type="number" min="1" value="1"></label>
          <label>정정가격<input id="kisCancelPrice" type="number" min="0" value="0"></label>
          <label>처리<select id="kisCancelMode"><option value="cancel">취소</option><option value="revise">정정</option></select></label>
          <label>거래소<select id="kisCancelExchange"><option>KRX</option><option>NXT</option><option>SOR</option></select></label>
        </div>
        <label class="switch kis-execute"><input id="kisCancelExecute" type="checkbox"> KIS API로 실제 요청 전송</label>
        <button id="kisSubmitCancel" class="danger" data-action-permission="action.order">정정·취소 검증</button>
      </div>
    </section>

    <section class="span-2" data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head"><h2>주문 · 체결 · 내부 원장</h2><div class="actions"><label class="trade-date-control">거래일 <input id="kisTradeDate" type="date"></label><button id="kisLoadExecutions">KIS 체결조회</button><button id="kisLoadLedger" class="primary">내부 원장</button><span id="kisTradeDateState" class="muted"></span></div></div>
      <div class="content">
        <div class="table-scroll kis-ledger-table"><table><thead><tr><th>시간</th><th>환경</th><th>상태</th><th>구분</th><th>종목</th><th>수량</th><th>가격</th><th>주문번호</th><th>전략</th></tr></thead><tbody id="kisLedgerRows"></tbody></table></div>
      </div>
    </section>

    <section class="span-2" data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head"><h2>전략별 실계좌 손익</h2><div class="actions"><span id="kisStrategyLedgerState" class="muted">조회 전</span><button id="kisReconcile" data-action-permission="action.order">KIS 체결 대사</button><button id="kisLoadStrategyLedger" class="primary">전략 원장</button></div></div>
      <div class="content"><p class="scan-note">동일 종목도 주문 전략별로 원가를 분리합니다. 해당 전략의 보유수량보다 많은 매도는 실제 전송 전에 차단됩니다.</p><div class="table-scroll"><table><thead><tr><th>전략</th><th>통화</th><th>실현손익</th><th>평가손익</th><th>총손익</th><th>수수료</th><th>세금</th><th>체결</th><th>비용상태</th></tr></thead><tbody id="kisStrategyRows"></tbody></table></div><div class="table-scroll"><table><thead><tr><th>전략</th><th>종목</th><th>거래소</th><th>수량</th><th>전략 평균원가</th><th>현재가</th><th>평가손익</th><th>원가총액</th></tr></thead><tbody id="kisStrategyPositionRows"></tbody></table></div><details class="status-panel"><summary>실제 수수료·세금 보정</summary><div class="content kis-form"><div class="grid"><label>주문번호<input id="kisFeeOrderNo"></label><label>수수료(KRW)<input id="kisActualFee" type="number" min="0" step="1" value="0"></label><label>세금(KRW)<input id="kisActualTax" type="number" min="0" step="1" value="0"></label></div><button id="kisAdjustFees" data-action-permission="action.order">실제 비용 반영</button></div></details></div>
    </section>

    <datalist id="kisStrategyOptions"><option value="manual-ui"><option value="scalp-fast"><option value="trend-protect"><option value="conservative-one"><option value="volume-breakout"></datalist>

    <section class="span-2" data-tab-panel="kis" data-page-permission="page.kis_domestic">
      <div class="section-head"><h2>KIS 응답</h2><span id="kisResultState" class="muted">Ready</span></div>
      <div class="content"><pre id="kisOutput">{}</pre></div>
    </section>

    <div class="market-switch span-2" data-tab-panel="trading" data-page-permission="page.paper">
      <span>거래시장</span>
      <strong id="marketUniverse">US · S&amp;P 500 + 단일종목 레버리지·인버스 ETF</strong>
    </div>

    <section class="ui-temporarily-hidden" data-tab-panel="trading" data-page-permission="page.realtime">
      <div class="section-head">
        <h2>실시간 종목 데이터</h2>
        <div class="actions">
          <label class="compact-control">갱신
            <input id="interval" type="number" min="2" step="1" value="10">
          </label>
          <button id="watchStart" class="primary">Start</button>
          <button id="watchStop">Stop</button>
        </div>
      </div>
      <div class="content">
        <input id="symbols" class="hidden-field" value="NVDA AAPL GOOGL MSFT AMZN META AVGO TSLA TSM BRK.B">
        <input id="detailSymbol" class="hidden-field" value="AAPL">
          <select id="quoteExchange" class="hidden-field"><option>NAS</option><option>NYS</option><option>AMS</option></select>
        <div class="realtime-board">
          <table class="realtime-table">
            <thead><tr><th>Symbol</th><th>Price</th><th>Volume</th><th>Session</th><th>Updated</th><th>Details</th></tr></thead>
            <tbody id="watchRows"></tbody>
          </table>
        </div>
      </div>
    </section>

    <section class="ui-temporarily-hidden" data-tab-panel="trading" data-page-permission="page.chart">
      <div class="section-head">
        <h2>가격 차트</h2>
        <div class="actions">
          <span id="chartSymbol" class="muted">No data</span>
          <button class="chart-mode" data-chart-mode="tick">Tick</button>
          <button class="chart-mode active" data-chart-mode="minute">1m</button>
          <button class="chart-mode" data-chart-mode="day">1D</button>
        </div>
      </div>
      <div class="content">
        <div class="chart-wrap">
          <div class="chart-meta">
            <div class="chart-stat"><span>Last</span><strong id="chartLast">-</strong></div>
            <div class="chart-stat"><span>Low</span><strong id="chartLow">-</strong></div>
            <div class="chart-stat"><span>High</span><strong id="chartHigh">-</strong></div>
            <div class="chart-stat"><span>Volume</span><strong id="chartVolume">-</strong></div>
          </div>
          <div id="priceChartScroll" class="chart-scroll">
            <canvas id="priceChart" width="900" height="320"></canvas>
          </div>
          <div id="chartTooltip" class="chart-tooltip"></div>
        </div>
      </div>
    </section>

    <section class="span-2" data-tab-panel="trading" data-page-permission="page.paper">
      <div class="section-head">
        <h2>키움 모의투자</h2>
        <span id="paperState" class="muted">키움 계좌 조회 중</span>
      </div>
      <div class="content">
        <div id="strategyTabs" class="strategy-tabs"></div>
        <div class="engine-activity-board">
          <div class="engine-activity-head">
            <strong>엔진 작업 현황</strong>
            <span id="engineActivityState" class="muted">상태 확인 중</span>
          </div>
          <div id="engineActivityGrid" class="engine-activity-grid"></div>
        </div>
        <div id="strategyControl" class="strategy-control" hidden>
          <span id="strategyControlName">-</span>
          <label class="strategy-toggle" title="OFF 시 자동 매매를 중지합니다. 단, 15:50 ET 종가 전 강제청산은 실행됩니다.">
            <input id="strategyEnabledToggle" type="checkbox" data-action-permission="action.strategy_control">
            <span class="strategy-toggle-track"><span class="strategy-toggle-knob"></span></span>
            <strong id="strategyEnabledLabel">ON</strong>
          </label>
          <span id="strategyControlState" class="muted">-</span>
        </div>
        <div class="paper-grid">
          <div class="paper-card"><span>평가자산</span><strong id="paperEquity">-</strong></div>
          <div class="paper-card"><span id="paperCashLabel">주문가능금액</span><strong id="paperCash">-</strong></div>
          <div class="paper-card" title="평가자산에서 주문가능금액과 보유평가금을 뺀 정산 잔액입니다."><span>정산대기금(추정)</span><strong id="paperSettlementPending">-</strong></div>
          <div class="paper-card"><span>보유평가금</span><strong id="paperPositionValue">-</strong></div>
          <div class="paper-card"><span>실현손익</span><strong id="paperRealizedPnl">-</strong></div>
          <div class="paper-card"><span>미실현손익</span><strong id="paperUnrealizedPnl">-</strong></div>
          <div class="paper-card"><span>총손익</span><strong id="paperPnl">-</strong></div>
        </div>
        <div class="table-scroll paper-position-scroll">
          <table>
            <thead><tr><th>Symbol</th><th>Qty</th><th>Entry</th><th>매수총액</th><th>Now</th><th>P/L</th><th>Return</th><th>Opened</th><th>Action</th></tr></thead>
            <tbody id="paperPositions"></tbody>
          </table>
        </div>
        <div style="height:12px"></div>
      <div class="paper-detail-grid">
          <div id="paperTradesScroll" class="table-scroll">
            <table>
              <thead><tr><th colspan="7"><div class="trade-history-head"><span>거래내역</span><label class="trade-date-control">거래일 <input id="paperTradeDate" type="date"><span id="paperTradeDateState" class="muted"></span></label></div></th></tr><tr><th>Time</th><th>Side</th><th>Symbol</th><th>Qty</th><th>Price</th><th>P/L</th><th>Reason</th></tr></thead>
              <tbody id="paperTrades"></tbody>
            </table>
          </div>
          <div class="return-panel">
            <div class="return-panel-head">
              <h3>수익률</h3>
              <div class="actions">
                <button class="return-mode active" data-return-mode="minute">1m</button>
                <button class="return-mode" data-return-mode="day">1D</button>
                <span id="paperReturnState">Waiting</span>
              </div>
            </div>
            <div id="paperReturnScroll" class="return-scroll">
              <canvas id="paperReturnChart" width="520" height="260"></canvas>
            </div>
            <div id="paperReturnTabs" class="return-tabs"></div>
          </div>
        </div>
      </div>
    </section>

    <section class="span-2" data-tab-panel="trading" data-page-permission="page.strategy">
      <div class="section-head">
        <h2 id="marketIntelligenceTitle">시장 뉴스·장전 전략</h2>
        <span id="marketIntelligenceState" class="muted">수집 대기</span>
      </div>
      <div class="content">
        <div class="paper-grid">
          <div class="paper-card"><span>시장 방향</span><strong id="marketDirection">-</strong></div>
          <div class="paper-card"><span>위험 등급</span><strong id="marketRisk">-</strong></div>
          <div class="paper-card"><span>진입 규모</span><strong id="marketSizeMultiplier">-</strong></div>
          <div class="paper-card"><span>소스 상태</span><strong id="marketSourceCount">-</strong></div>
          <div class="paper-card" data-kr-only style="display:none"><span>OpenDART 공시</span><strong id="marketDartState">-</strong></div>
        </div>
        <div id="marketStrategySummary" class="market-strategy-summary muted">시장정보 수집 대기</div>
        <div class="market-intelligence-grid">
          <div>
            <h3>최신 뉴스·공시</h3>
            <div id="marketHeadlineList" class="market-intelligence-list"><span class="muted">대기 중</span></div>
          </div>
          <div>
            <h3>주요 경제일정</h3>
            <div id="marketEventList" class="market-intelligence-list"><span class="muted">대기 중</span></div>
          </div>
        </div>
        <div id="marketSourceList" class="market-source-list"></div>
      </div>
    </section>

    <section data-tab-panel="trading" data-page-permission="page.output">
      <div class="section-head">
        <h2>응답</h2>
        <span id="resultState" class="muted">Ready</span>
      </div>
      <div class="content">
        <pre id="output">{}</pre>
      </div>
    </section>
    <section class="span-2" data-tab-panel="admin" data-admin-only>
      <div class="section-head">
        <h2>권한 관리</h2>
        <span id="adminState" class="muted">Admin only</span>
      </div>
      <div class="content">
        <div id="userAdminList" class="user-admin-list"></div>
      </div>
    </section>
  </main>
  <script src="/static/view.js"></script>

</body>
</html>
"""


if __name__ == "__main__":
    raise SystemExit(main())
