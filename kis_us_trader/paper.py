from __future__ import annotations

import argparse
import json
import os
import re
import signal
import statistics
import sys
import time
from collections import defaultdict, deque
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import pg8000.dbapi
import requests

from .collector import (
    FORCED_US_TARGET_SYMBOLS,
    LARGECAP_GAINERS_SYMBOLS,
    KOREA_TOP_GAINERS_SYMBOLS,
    KOREA_FIXED_TARGETS,
    MARKETCAP_TOP_SYMBOLS,
    SCREENER_SYMBOLS,
    SEMICONDUCTOR_TOP_SYMBOLS,
    SECTOR_GAINERS_SYMBOLS,
    SP500_SYMBOLS,
    TOP_GAINERS_SYMBOLS,
    US_WATCH_ONLY_SYMBOLS,
    US_SINGLE_STOCK_ETF_DETAILS,
    US_SINGLE_STOCK_ETF_PAIRS,
    US_SINGLE_STOCK_ETF_SYMBOLS,
    US_SINGLE_STOCK_INVERSE_ETFS,
    PostgresSink,
    fetch_largecap_top_gainers,
    fetch_korea_top_gainers,
    fetch_marketcap_semiconductor_symbols,
    fetch_sp500_constituents,
    fetch_top_semiconductor_symbols,
    fetch_top_sector_symbols,
    fetch_us_top_gainers,
    read_custom_symbols,
    unique_symbols,
)
from .config import load_dotenv
from .kr_directional import (
    KOREA_DIRECTIONAL_INVERSE_SYMBOLS,
    KOREA_DIRECTIONAL_LEVERAGED_SYMBOLS,
    KOREA_DIRECTIONAL_PAIRS,
    KOREA_DIRECTIONAL_STRATEGY_NAME,
    KOREA_DIRECTIONAL_SYMBOLS,
    KOREA_INDEX_INVERSE_SYMBOLS,
)
from .market_strategy import candidate_sort_key as market_candidate_sort_key
from .market_strategy import market_entry_allowed, profile_for
from .market_intelligence import (
    MarketIntelligenceWorker,
    market_context_from_candidates,
    read_snapshot as read_market_intelligence,
    update_market_context,
)

KST = timezone(timedelta(hours=9))
ET = ZoneInfo("America/New_York")
ACCOUNT_ID = "scalp-sim"
STARTING_CASH = Decimal("1000")
STOP_LOSS_PCT = Decimal("0.010")
LEVERAGED_STOP_LOSS_PCT = Decimal("0.015")
TAKE_PROFIT_PCT = Decimal("0.010")
TRAILING_STOP_PCT = Decimal("0.006")
MIN_HOLD_MINUTES = 120
MAX_HOLD_MINUTES = 120
ENTRY_MIN_TREND_60M = Decimal("0.10")
ENTRY_MIN_MOMENTUM_15M = Decimal("0.05")
MAX_OPEN_POSITIONS = 2
POSITION_TARGET_FRACTION = Decimal("0.50")
CASH_RESERVE_FRACTION = Decimal("0.02")
MIN_TRADE_NOTIONAL = Decimal("10")
# US paper orders are allowed only during the regular session.  The final ten
# minutes remain reserved for mandatory liquidation, so new entries stop at
# 15:50 ET even though the exchange closes at 16:00 ET.
TRADING_START_ET = (profile_for("US").opening_hour, profile_for("US").opening_minute)
FORCED_LIQUIDATION_ET = (15, 50)
REGULAR_CLOSE_ET = (16, 0)
EXCLUSIVE_SYMBOL_GROUPS = (
    {"SOXL", "SOXS"},
    {"TQQQ", "SQQQ"},
    KOREA_INDEX_INVERSE_SYMBOLS,
    *KOREA_DIRECTIONAL_PAIRS,
    *({leveraged, inverse} for _underlying, leveraged, inverse, _sector in US_SINGLE_STOCK_ETF_PAIRS),
)
LEVERAGED_SYMBOLS = {
    "SOXL", "SOXS", "122630.KS", "0193W0.KS", "0193T0.KS", "0193L0.KS", "0197X0.KS", "252670.KS",
    *US_SINGLE_STOCK_ETF_SYMBOLS,
}
PROTECTED_STRATEGY_NAME = "trend-protect"
CONSERVATIVE_STRATEGY_NAME = "conservative-one"
REENTRY_COOLDOWN_MINUTES = 60
DATA_COLLECTION_COOLDOWN_MINUTES = 5
DAYBAN_STOP_WINDOW_MINUTES = 10
DAYBAN_STOP_COUNT = 2
HIGH_RISK_CUSTOM_SYMBOLS = {"JLHL", "SNXX"}
HIGH_RISK_TARGET_FRACTION = Decimal("0.15")
CONSERVATIVE_LEVERAGED_FRACTION = Decimal("0.20")
SINGLE_STOCK_ETF_TARGET_FRACTION = Decimal("0.20")
CONSERVATIVE_DAILY_LOSS_PCT = Decimal("0.02")
CONSERVATIVE_PAUSE_MINUTES = 60
STRATEGY_DAILY_LOSS_PCT = Decimal("0.02")
MARKET_DAILY_LOSS_PCT = Decimal("0.03")
STAGNANT_MIN_HOLD_MINUTES = 15
DATA_COLLECTION_STAGNANT_MIN_HOLD_MINUTES = 5
DEFENSIVE_BREADTH_THRESHOLD = Decimal("0.30")
INVERSE_SYMBOLS = {
    "114800.KS", "252670.KS", "0193L0.KS", "0197X0.KS", "SQQQ", "SOXS",
    *US_SINGLE_STOCK_INVERSE_ETFS,
}
KOREA_FUND_NAME_PREFIXES = (
    "ACE ",
    "ARIRANG ",
    "HANARO ",
    "KBSTAR ",
    "KIWOOM ",
    "KODEX ",
    "KOSEF ",
    "PLUS ",
    "RISE ",
    "SOL ",
    "TIGER ",
    "TIMEFOLIO ",
    "WON ",
)
KOREA_OPENING_LONG_SYMBOLS = {"005930.KS", "000660.KS", "091160.KS", "091230.KS", "395160.KS"}
KOREA_OPENING_INVERSE_SYMBOLS = KOREA_INDEX_INVERSE_SYMBOLS
KOREA_OPENING_END_MINUTES = 9 * 60 + 10
STOP_GUARD_STATE: dict[str, dict[str, Any]] = {}
KR_REBOUND_CONFIRMATION_STATE: dict[tuple[str, str], dict[str, Any]] = {}
US_SECTOR_STOP_EVENTS: dict[str, deque[datetime]] = defaultdict(deque)
US_SECTOR_PAUSE_UNTIL: dict[str, datetime] = {}
_US_SECTOR_BY_SYMBOL: dict[str, str] = {
    "QQQ": "Technology",
    "TQQQ": "Technology",
    "SQQQ": "Technology",
    "SOXL": "Semiconductors",
    "SOXS": "Semiconductors",
    **{symbol: str(details["sector"]) for symbol, details in US_SINGLE_STOCK_ETF_DETAILS.items()},
}
_US_INDUSTRY_BY_SYMBOL: dict[str, str] = {}
PAPER_ENGINE_LOCK_NAMESPACE = 1279870041
PAPER_ENGINE_MARKET_KEYS = {"US": 1, "KR": 2}
RANK_CANDIDATE_CACHE_SECONDS = 30.0
KR_RANK_CANDIDATE_CACHE_SECONDS = 10.0
KR_UNIVERSE_CACHE_SECONDS = 300.0
DEFAULT_KR_BRIDGE_STATUS_FILE = "logs/kr-kiwoom-ws-status.json"
KR_INDEX_CONTEXT_CACHE_SECONDS = 15.0
_RANK_CANDIDATE_CACHE: tuple[float, tuple[str, tuple[str, ...], str], list[Candidate]] | None = None
_RESOLVED_SYMBOL_CACHE: dict[tuple[str, str], tuple[float, list[str]]] = {}
_KR_INDEX_CONTEXT_CACHE: tuple[float, dict[str, Any]] | None = None


@dataclass(frozen=True)
class Candidate:
    symbol: str
    exchange: str
    signal: str
    score: Decimal
    last: Decimal
    metrics: dict[str, Any]


@dataclass(frozen=True)
class StrategyConfig:
    account_id: str
    name: str
    max_positions: int = MAX_OPEN_POSITIONS
    target_fraction: Decimal = POSITION_TARGET_FRACTION
    min_trend_60m: Decimal = ENTRY_MIN_TREND_60M
    min_momentum_15m: Decimal = ENTRY_MIN_MOMENTUM_15M
    stop_loss_pct: Decimal = STOP_LOSS_PCT
    take_profit_pct: Decimal | None = TAKE_PROFIT_PCT
    trailing_stop_pct: Decimal = TRAILING_STOP_PCT
    min_hold_minutes: int = MIN_HOLD_MINUTES
    max_hold_minutes: int = MAX_HOLD_MINUTES
    protect_trigger_pct: Decimal | None = None
    protect_lock_pct: Decimal = Decimal("0")
    trail_trigger_pct: Decimal | None = None
    rebalance_only_when_faded: bool = False
    market: str = "US"
    currency: str = "USD"
    min_momentum_5m: Decimal | None = None
    daily_loss_limit_pct: Decimal | None = STRATEGY_DAILY_LOSS_PCT


STRATEGIES = (
    StrategyConfig(
        account_id="paper-scalp",
        name="scalp-fast",
        target_fraction=Decimal("0.20"),
        # Give normal equities enough room for quote latency and trading costs.
        stop_loss_pct=Decimal("0.008"),
        take_profit_pct=Decimal("0.008"),
        protect_trigger_pct=Decimal("0.004"),
        protect_lock_pct=Decimal("0.002"),
        trail_trigger_pct=Decimal("0.006"),
        trailing_stop_pct=Decimal("0.0035"),
        max_hold_minutes=60,
    ),
    StrategyConfig(
        account_id="paper-trend",
        name="trend-protect",
        # Keep the underperforming sleeve available for validation while
        # deploying less than half of its former per-position exposure.
        target_fraction=Decimal("0.12"),
        min_trend_60m=Decimal("0.50"),
        min_momentum_15m=Decimal("0.15"),
        min_momentum_5m=Decimal("0.05"),
        stop_loss_pct=Decimal("0.010"),
        take_profit_pct=Decimal("0.012"),
        protect_trigger_pct=Decimal("0.004"),
        protect_lock_pct=Decimal("0.002"),
        trail_trigger_pct=Decimal("0.007"),
        trailing_stop_pct=Decimal("0.004"),
        max_hold_minutes=120,
        rebalance_only_when_faded=True,
    ),
    StrategyConfig(
        account_id="paper-conservative",
        name="conservative-one",
        max_positions=2,
        target_fraction=Decimal("0.40"),
        min_trend_60m=Decimal("0.25"),
        min_momentum_15m=Decimal("0.08"),
        min_momentum_5m=Decimal("0.03"),
        stop_loss_pct=Decimal("0.008"),
        take_profit_pct=Decimal("0.008"),
        protect_trigger_pct=Decimal("0.0035"),
        protect_lock_pct=Decimal("0.002"),
        trail_trigger_pct=Decimal("0.006"),
        trailing_stop_pct=Decimal("0.0035"),
        max_hold_minutes=90,
        rebalance_only_when_faded=True,
        daily_loss_limit_pct=CONSERVATIVE_DAILY_LOSS_PCT,
    ),
    StrategyConfig(
        account_id="paper-breakout",
        name="volume-breakout",
        target_fraction=Decimal("0.30"),
        min_trend_60m=Decimal("0.40"),
        min_momentum_15m=Decimal("0.20"),
        min_momentum_5m=Decimal("0.15"),
        stop_loss_pct=Decimal("0.010"),
        take_profit_pct=Decimal("0.008"),
        protect_trigger_pct=Decimal("0.004"),
        protect_lock_pct=Decimal("0.002"),
        trail_trigger_pct=Decimal("0.006"),
        trailing_stop_pct=Decimal("0.004"),
        max_hold_minutes=60,
    ),
)

KR_STRATEGIES = tuple(
    replace(strategy, account_id=f"kr-{strategy.account_id}", market="KR", currency="KRW")
    for strategy in STRATEGIES
)
KR_DIRECTIONAL_STRATEGY = StrategyConfig(
    account_id="kr-paper-directional",
    name=KOREA_DIRECTIONAL_STRATEGY_NAME,
    max_positions=1,
    target_fraction=Decimal("1.00"),
    min_trend_60m=Decimal("0.10"),
    min_momentum_15m=Decimal("0.05"),
    min_momentum_5m=Decimal("0.05"),
    stop_loss_pct=Decimal("0.008"),
    take_profit_pct=Decimal("0.012"),
    protect_trigger_pct=Decimal("0.008"),
    protect_lock_pct=Decimal("0.002"),
    trail_trigger_pct=Decimal("0.010"),
    trailing_stop_pct=Decimal("0.004"),
    min_hold_minutes=5,
    max_hold_minutes=120,
    rebalance_only_when_faded=True,
    market="KR",
    currency="KRW",
    daily_loss_limit_pct=Decimal("0.02"),
)
ALL_STRATEGIES = STRATEGIES + KR_STRATEGIES + (KR_DIRECTIONAL_STRATEGY,)


def acquire_paper_engine_lock(database_url: str, market: str) -> Any | None:
    """Hold one PostgreSQL session lock per market for the process lifetime."""
    market_key = PAPER_ENGINE_MARKET_KEYS.get(market.upper())
    if market_key is None:
        raise ValueError(f"unsupported paper market: {market}")
    parsed = urlparse(database_url)
    conn = pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )
    conn.autocommit = True
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT pg_try_advisory_lock(%s, %s)", (PAPER_ENGINE_LOCK_NAMESPACE, market_key))
            row = cur.fetchone()
        finally:
            cur.close()
    except Exception:
        conn.close()
        raise
    if not row or not bool(row[0]):
        conn.close()
        return None
    return conn


def release_paper_engine_lock(conn: Any, market: str) -> None:
    market_key = PAPER_ENGINE_MARKET_KEYS[market.upper()]
    cur = conn.cursor()
    try:
        cur.execute("SELECT pg_advisory_unlock(%s, %s)", (PAPER_ENGINE_LOCK_NAMESPACE, market_key))
    finally:
        cur.close()
        conn.close()


def pause_paper_engines(database_url: str, market: str) -> dict[str, bool]:
    """Temporarily disable strategy accounts for a manual order.

    The mock-order executor continues to consume the explicitly created
    manual intent, while every strategy loop observes ``trading_enabled`` and
    leaves the market untouched until the request is complete.
    """
    market = market.upper()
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
            "SELECT account_id,trading_enabled FROM paper_accounts WHERE market=%s",
            (market,),
        )
        previous = {str(row[0]): bool(row[1]) for row in cur.fetchall()}
        cur.execute(
            "UPDATE paper_accounts SET trading_enabled=false, updated_at=%s WHERE market=%s",
            (now(), market),
        )
        return previous
    finally:
        cur.close()
        conn.close()


def resume_paper_engines(database_url: str, previous: dict[str, bool]) -> None:
    """Restore the exact strategy enablement state saved by a manual order."""
    if not previous:
        return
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
        for account_id, enabled in previous.items():
            cur.execute(
                "UPDATE paper_accounts SET trading_enabled=%s, updated_at=%s WHERE account_id=%s",
                (enabled, now(), account_id),
            )
    finally:
        cur.close()
        conn.close()


class PaperStore:
    def __init__(self, database_url: str, account_id: str = ACCOUNT_ID, connection: Any | None = None) -> None:
        self.account_id = account_id
        self._owns_connection = connection is None
        if connection is None:
            parsed = urlparse(database_url)
            connection = pg8000.dbapi.connect(
                user=parsed.username,
                password=parsed.password,
                host=parsed.hostname,
                port=parsed.port or 5432,
                database=parsed.path.lstrip("/"),
            )
        self.conn = connection
        self.conn.autocommit = True

    def close(self) -> None:
        if self._owns_connection:
            self.conn.close()

    def ensure_schema(self) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS paper_accounts (
                    account_id TEXT PRIMARY KEY,
                    starting_cash NUMERIC(18, 6) NOT NULL,
                    cash NUMERIC(18, 6) NOT NULL,
                    realized_pnl NUMERIC(18, 6) NOT NULL DEFAULT 0,
                    trading_enabled BOOLEAN NOT NULL DEFAULT true,
                    market TEXT NOT NULL DEFAULT 'US',
                    currency TEXT NOT NULL DEFAULT 'USD',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            cur.execute("ALTER TABLE paper_accounts ADD COLUMN IF NOT EXISTS trading_enabled BOOLEAN NOT NULL DEFAULT true")
            cur.execute("ALTER TABLE paper_accounts ADD COLUMN IF NOT EXISTS market TEXT NOT NULL DEFAULT 'US'")
            cur.execute("ALTER TABLE paper_accounts ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT 'USD'")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS paper_positions (
                    account_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    qty NUMERIC(20, 8) NOT NULL,
                    avg_entry NUMERIC(18, 6) NOT NULL,
                    highest_price NUMERIC(18, 6) NOT NULL,
                    opened_at TIMESTAMPTZ NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL,
                    strategy_snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
                    PRIMARY KEY (account_id, symbol)
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS paper_trades (
                    id BIGSERIAL PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    ts TIMESTAMPTZ NOT NULL,
                    side TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    qty NUMERIC(20, 8) NOT NULL,
                    price NUMERIC(18, 6) NOT NULL,
                    notional NUMERIC(18, 6) NOT NULL,
                    cash_after NUMERIC(18, 6) NOT NULL,
                    realized_pnl NUMERIC(18, 6),
                    reason TEXT NOT NULL,
                    restriction_exempt BOOLEAN NOT NULL DEFAULT false,
                    strategy_snapshot JSONB NOT NULL DEFAULT '{}'::jsonb
                )
                """
            )
            cur.execute("ALTER TABLE paper_trades ADD COLUMN IF NOT EXISTS restriction_exempt BOOLEAN NOT NULL DEFAULT false")
            cur.execute(
                """UPDATE paper_trades
                   SET restriction_exempt = true
                   WHERE restriction_exempt = false
                     AND (reason = 'manual-close' OR strategy_snapshot->>'manual' = 'true')"""
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS paper_equity_snapshots (
                    id BIGSERIAL PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    ts TIMESTAMPTZ NOT NULL,
                    cash NUMERIC(18, 6) NOT NULL,
                    equity NUMERIC(18, 6) NOT NULL,
                    position_value NUMERIC(18, 6) NOT NULL,
                    unrealized_pnl NUMERIC(18, 6) NOT NULL,
                    open_positions INTEGER NOT NULL,
                    top_candidate JSONB
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS kiwoom_broker_equity_snapshots (
                    id BIGSERIAL PRIMARY KEY,
                    market TEXT NOT NULL,
                    account_id TEXT NOT NULL DEFAULT '',
                    bucket TIMESTAMPTZ NOT NULL,
                    ts TIMESTAMPTZ NOT NULL,
                    starting_equity NUMERIC(20, 6) NOT NULL,
                    cash NUMERIC(20, 6) NOT NULL,
                    equity NUMERIC(20, 6) NOT NULL,
                    position_value NUMERIC(20, 6) NOT NULL,
                    realized_pnl NUMERIC(20, 6) NOT NULL,
                    unrealized_pnl NUMERIC(20, 6) NOT NULL,
                    total_pnl NUMERIC(20, 6) NOT NULL,
                    open_positions INTEGER NOT NULL,
                    source TEXT NOT NULL DEFAULT 'kiwoom-mock-broker',
                    UNIQUE (market, account_id, bucket)
                )
                """
            )
            cur.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_kiwoom_broker_equity_history
                ON kiwoom_broker_equity_snapshots (market, account_id, ts)
                """
            )
        finally:
            cur.close()

    def reset_account(self, starting_cash: Decimal = STARTING_CASH, market: str = "US", currency: str = "USD") -> None:
        cur = self.conn.cursor()
        try:
            cur.execute("DELETE FROM paper_positions WHERE account_id = %s", (self.account_id,))
            cur.execute("DELETE FROM paper_trades WHERE account_id = %s", (self.account_id,))
            cur.execute("DELETE FROM paper_equity_snapshots WHERE account_id = %s", (self.account_id,))
            cur.execute(
                """
                INSERT INTO paper_accounts (account_id, starting_cash, cash, realized_pnl, market, currency, created_at, updated_at)
                VALUES (%s, %s, %s, 0, %s, %s, %s, %s)
                ON CONFLICT (account_id) DO UPDATE
                SET starting_cash = EXCLUDED.starting_cash,
                    cash = EXCLUDED.cash,
                    realized_pnl = 0,
                    market = EXCLUDED.market,
                    currency = EXCLUDED.currency,
                    created_at = EXCLUDED.created_at,
                    updated_at = EXCLUDED.updated_at
                """,
                (self.account_id, starting_cash, starting_cash, market, currency, now(), now()),
            )
        finally:
            cur.close()

    def ensure_account(self, starting_cash: Decimal = STARTING_CASH, market: str = "US", currency: str = "USD") -> None:
        cur = self.conn.cursor()
        try:
            cur.execute("SELECT 1 FROM paper_accounts WHERE account_id = %s", (self.account_id,))
            if cur.fetchone() is None:
                cur.execute(
                    """
                    INSERT INTO paper_accounts (account_id, starting_cash, cash, realized_pnl, market, currency)
                    VALUES (%s, %s, %s, 0, %s, %s)
                    """,
                    (self.account_id, starting_cash, starting_cash, market, currency),
                )
        finally:
            cur.close()

    def account(self) -> dict[str, Any]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                "SELECT account_id, starting_cash, cash, realized_pnl, trading_enabled, market, currency, created_at, updated_at FROM paper_accounts WHERE account_id = %s",
                (self.account_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("paper account is not initialized")
            return {
                "account_id": row[0],
                "starting_cash": decimal_value(row[1]),
                "cash": decimal_value(row[2]),
                "realized_pnl": decimal_value(row[3]),
                "trading_enabled": bool(row[4]),
                "market": row[5],
                "currency": row[6],
                "created_at": row[7].isoformat(),
                "updated_at": row[8].isoformat(),
            }
        finally:
            cur.close()

    def trading_enabled(self) -> bool:
        cur = self.conn.cursor()
        try:
            cur.execute("SELECT trading_enabled FROM paper_accounts WHERE account_id = %s", (self.account_id,))
            row = cur.fetchone()
            return bool(row and row[0])
        finally:
            cur.close()

    def set_trading_enabled(self, enabled: bool) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                "UPDATE paper_accounts SET trading_enabled = %s, updated_at = %s WHERE account_id = %s",
                (enabled, now(), self.account_id),
            )
            if cur.rowcount != 1:
                raise ValueError("paper account not found")
        finally:
            cur.close()

    def open_positions(self) -> list[dict[str, Any]]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT account_id, symbol, exchange, qty, avg_entry, highest_price, opened_at, updated_at, strategy_snapshot
                FROM paper_positions
                WHERE account_id = %s
                ORDER BY opened_at
                """,
                (self.account_id,),
            )
            return [position_row(row) for row in cur.fetchall()]
        finally:
            cur.close()

    def recent_broker_entry_failures(self, market: str, reference: datetime | None = None) -> set[str]:
        """Temporarily suppress entries rejected by broker instrument rules.

        A bad exchange mapping otherwise creates a new paper BUY every engine
        cycle, which is both noisy and misleading.  This guard only covers
        broker instrument/venue failures and the Kiwoom mock's restricted-
        instrument response; ordinary risk-limit rejections are not treated
        as a symbol ban.
        """
        market_code = str(market).upper()
        if market_code == "US":
            table = "kiwoom_us_mock_order_ledger"
            error_filter = "error ILIKE '%%1903%%' OR error ILIKE '%%unable to resolve US exchange%%'"
        elif market_code == "KR":
            table = "kiwoom_mock_order_ledger"
            error_filter = "error ILIKE '%%RC4007%%' OR error ILIKE '%%매매제한 종목%%'"
        else:
            return set()
        minutes = data_collection_minutes("PAPER_BROKER_ENTRY_FAILURE_COOLDOWN_MINUTES", 30)
        reference = reference or now()
        cur = self.conn.cursor()
        try:
            cur.execute(
                f"""SELECT DISTINCT symbol
                    FROM {table}
                    WHERE account_id=%s AND side='buy' AND status='REJECTED'
                      AND updated_at >= %s
                      AND ({error_filter})""",
                (self.account_id, reference - timedelta(minutes=minutes)),
            )
            failures: set[str] = set()
            for row in cur.fetchall():
                if not row or not row[0]:
                    continue
                symbol = str(row[0]).upper()
                failures.add(symbol)
                if market_code == "KR" and not symbol.endswith((".KS", ".KQ")):
                    # The Kiwoom order ledger stores domestic codes without
                    # the market suffix while candidates retain it.
                    failures.update({f"{symbol}.KS", f"{symbol}.KQ"})
            return failures
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return set()
        finally:
            cur.close()

    def active_broker_entry_symbols(self, market: str) -> set[str]:
        """Return symbols with an in-flight broker BUY for this strategy.

        A limit BUY is recorded locally before Kiwoom accepts or fills it.  If
        the next paper cycle only looks at ``paper_positions``, it can emit a
        second BUY for the same symbol while the first order is still open.
        Keep the symbol out of the entry candidate set until that intent is
        terminal; the broker executor remains the single owner of retries.
        """
        market_code = str(market).upper()
        if market_code not in {"US", "KR"}:
            return set()
        cur = self.conn.cursor()
        try:
            table = "kiwoom_us_mock_order_ledger" if market_code == "US" else "kiwoom_mock_order_ledger"
            session_start = market_day_start(now(), market_code)
            cur.execute(
                f"""SELECT DISTINCT symbol
                   FROM {table}
                   WHERE account_id=%s AND side='buy'
                     AND created_at >= %s
                     AND status IN ('PENDING','SUBMITTED','PARTIAL','UNKNOWN')""",
                (self.account_id, session_start),
            )
            symbols = {str(row[0]).upper() for row in cur.fetchall() if row and row[0]}
            if market_code == "KR":
                for symbol in tuple(symbols):
                    if not symbol.endswith((".KS", ".KQ")):
                        symbols.update({f"{symbol}.KS", f"{symbol}.KQ"})
            return symbols
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return set()
        finally:
            cur.close()

    def daily_symbol_entry_limit_symbols(
        self,
        market: str,
        symbols: set[str] | list[str],
        reference: datetime | None = None,
    ) -> set[str]:
        """Return symbols that already consumed their automatic daily entries.

        A symbol can repeatedly satisfy a short-lived signal after a stop or
        partial exit.  The durable trade ledger is the right place to limit
        that churn; manual trades are excluded by their ``manual-*`` reason.
        A limit of zero disables this guard.
        """
        market_code = str(market).upper()
        if market_code not in {"US", "KR"}:
            return set()
        try:
            limit = int(os.getenv(f"PAPER_{market_code}_DAILY_SYMBOL_ENTRY_LIMIT", "0").strip())
        except ValueError:
            limit = 0
        if limit <= 0 or not symbols:
            return set()
        reference = reference or now()
        zone = KST if market_code == "KR" else ET
        local = reference.astimezone(zone)
        start = local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
        end = (local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).astimezone(KST)
        requested = sorted({str(symbol).upper() for symbol in symbols if str(symbol).strip()})
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT symbol
                   FROM paper_trades
                   WHERE account_id = %s AND side = 'BUY'
                     AND ts >= %s AND ts < %s
                     AND symbol = ANY(%s)
                     AND NOT restriction_exempt
                     AND reason NOT LIKE 'manual-%%'
                   GROUP BY symbol
                   HAVING COUNT(*) >= %s""",
                (self.account_id, start, end, requested, limit),
            )
            return {str(row[0]).upper() for row in cur.fetchall() if row and row[0]}
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return set()
        finally:
            cur.close()

    def broker_entry_limit_reached(self, market: str, reference: datetime | None = None) -> bool:
        """Return whether today's Kiwoom mock buy budget has been exhausted."""
        market_code = str(market).upper()
        if market_code not in {"US", "KR"}:
            return False
        if market_code == "KR" and os.getenv("PAPER_KR_BROKER_DAILY_LIMIT_ENABLED", "true").strip().lower() in {
            "0",
            "false",
            "no",
            "off",
        }:
            return False
        if market_code == "US" and os.getenv("PAPER_US_BROKER_DAILY_LIMIT_ENABLED", "true").strip().lower() in {
            "0",
            "false",
            "no",
            "off",
        }:
            # The US Kiwoom mock executor treats a non-positive daily notional
            # as unlimited. Ignore historical BLOCKED rows as well so a limit
            # reached earlier in the session does not keep the mock engine
            # halted after the setting is relaxed.
            return False
        remaining = self.broker_entry_notional_remaining(market_code, reference)
        if remaining is not None and remaining < MIN_TRADE_NOTIONAL:
            return True
        table = "kiwoom_us_mock_order_ledger" if market_code == "US" else "kiwoom_mock_order_ledger"
        reference = reference or now()
        zone = KST if market_code == "KR" else ET
        day_start = reference.astimezone(zone).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
        cur = self.conn.cursor()
        try:
            cur.execute(
                f"""SELECT 1
                    FROM {table}
                    WHERE side='buy'
                      AND status='BLOCKED'
                      AND created_at >= %s
                      AND error ILIKE '%%daily order notional limit reached%%'
                    LIMIT 1""",
                (day_start,),
            )
            return cur.fetchone() is not None
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return False
        finally:
            cur.close()

    def broker_entry_notional_remaining(
        self,
        market: str,
        reference: datetime | None = None,
    ) -> Decimal | None:
        """Return the remaining automatic-buy budget for the local market day.

        Count durable paper BUY intents instead of only open broker requests.
        Filled orders therefore remain in the daily total, while executor
        rollbacks disappear with their deleted paper trade. Manual requests
        and restriction-exempt trades never consume the automatic budget.
        ``None`` means that the proactive cap is disabled.
        """
        market_code = str(market).upper()
        if market_code not in {"US", "KR"}:
            return None
        if not env_enabled(f"PAPER_{market_code}_BROKER_DAILY_LIMIT_ENABLED"):
            return None
        limit = decimal_env(f"PAPER_{market_code}_MAX_DAILY_ENTRY_NOTIONAL", "0")
        if limit <= 0:
            return None
        reference = reference or now()
        zone = KST if market_code == "KR" else ET
        local = reference.astimezone(zone)
        start = local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
        end = (local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).astimezone(KST)
        account_pattern = "kr-paper-%" if market_code == "KR" else "paper-%"
        symbol_clause = "symbol LIKE '%.K_'" if market_code == "KR" else "symbol NOT LIKE '%.K_'"
        cur = self.conn.cursor()
        try:
            cur.execute(
                f"""SELECT COALESCE(SUM(notional), 0),
                           COALESCE(SUM(notional) FILTER (WHERE account_id=%s), 0)
                    FROM paper_trades
                    WHERE account_id LIKE %s
                      AND side='BUY'
                      AND ts >= %s AND ts < %s
                      AND {symbol_clause}
                      AND NOT restriction_exempt
                      AND reason NOT LIKE 'manual-%%'""",
                (self.account_id, account_pattern, start, end),
            )
            used, strategy_used = cur.fetchone()
            global_remaining = max(Decimal("0"), limit - Decimal(str(used or 0)))
            strategy_limit = decimal_env(
                f"PAPER_{market_code}_MAX_DAILY_ENTRY_NOTIONAL_PER_STRATEGY",
                "0",
            )
            if strategy_limit <= 0:
                return global_remaining
            strategy_remaining = max(
                Decimal("0"),
                strategy_limit - Decimal(str(strategy_used or 0)),
            )
            return min(global_remaining, strategy_remaining)
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            # A failed risk query must fail closed when the cap is enabled.
            return Decimal("0")
        finally:
            cur.close()

    def other_strategy_symbols(self, market: str, ignored_account_ids: set[str] | None = None) -> set[str]:
        cur = self.conn.cursor()
        try:
            ignored = sorted((ignored_account_ids or set()) | {self.account_id})
            cur.execute(
                """
                SELECT DISTINCT p.symbol
                FROM paper_positions p
                JOIN paper_accounts a ON a.account_id = p.account_id
                WHERE a.market = %s AND NOT (p.account_id = ANY(%s))
                """,
                (market, ignored),
            )
            return {str(row[0]) for row in cur.fetchall()}
        finally:
            cur.close()

    def recently_exited_market_symbols(
        self,
        market: str,
        minutes: int = REENTRY_COOLDOWN_MINUTES,
        ignored_account_ids: set[str] | None = None,
    ) -> set[str]:
        cur = self.conn.cursor()
        try:
            ignored = sorted(ignored_account_ids or set())
            cur.execute(
                """
                SELECT DISTINCT t.symbol
                FROM paper_trades t
                JOIN paper_accounts a ON a.account_id = t.account_id
                WHERE a.market = %s AND t.side = 'SELL' AND t.ts >= %s
                  AND NOT t.restriction_exempt
                  AND NOT (t.account_id = ANY(%s))
                """,
                (market, now() - timedelta(minutes=minutes), ignored),
            )
            return {str(row[0]) for row in cur.fetchall()}
        finally:
            cur.close()

    def recently_stopped_market_symbols(
        self,
        market: str,
        minutes: int,
        ignored_account_ids: set[str] | None = None,
    ) -> set[str]:
        """Return symbols stopped recently across strategy sleeves.

        A stop-loss is a stronger signal than an ordinary rotation exit.  Keep
        it out of every strategy's candidate set for the longer, explicit
        stop-reentry window so another sleeve cannot immediately buy the same
        falling instrument after one sleeve was stopped.
        """
        cur = self.conn.cursor()
        try:
            ignored = sorted(ignored_account_ids or set())
            cur.execute(
                """
                SELECT DISTINCT t.symbol
                  FROM paper_trades t
                  JOIN paper_accounts a ON a.account_id = t.account_id
                 WHERE a.market = %s
                   AND t.side = 'SELL'
                   AND t.reason ILIKE 'stop-loss%%'
                   AND t.ts >= %s
                   AND NOT t.restriction_exempt
                   AND NOT (t.account_id = ANY(%s))
                """,
                (market, now() - timedelta(minutes=max(0, minutes)), ignored),
            )
            return {str(row[0]) for row in cur.fetchall()}
        finally:
            cur.close()

    def latest_trades(self, limit: int = 200) -> list[dict[str, Any]]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT ts, side, symbol, exchange, qty, price, notional, cash_after, realized_pnl, reason,
                       restriction_exempt, strategy_snapshot
                FROM paper_trades
                WHERE account_id = %s
                ORDER BY id DESC
                LIMIT %s
                """,
                (self.account_id, limit),
            )
            return [trade_row(row) for row in cur.fetchall()]
        finally:
            cur.close()

    def trades_for_date(self, trade_date: date, market: str, limit: int = 500) -> list[dict[str, Any]]:
        """Return paper fills for one market-local calendar date.

        ``paper_trades.ts`` is stored as ``timestamptz``.  Converting it in
        PostgreSQL (rather than comparing a formatted string in the browser)
        keeps the US session on America/New_York while Korean trades remain
        on Asia/Seoul, including daylight-saving transitions.
        """
        zone = "America/New_York" if str(market).upper() == "US" else "Asia/Seoul"
        start = datetime.combine(trade_date, datetime.min.time(), tzinfo=ZoneInfo(zone))
        end = start + timedelta(days=1)
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT ts, side, symbol, exchange, qty, price, notional, cash_after, realized_pnl, reason,
                       restriction_exempt, strategy_snapshot
                FROM paper_trades
                WHERE account_id = %s AND ts >= %s AND ts < %s
                ORDER BY id DESC
                LIMIT %s
                """,
                (self.account_id, start.astimezone(KST), end.astimezone(KST), max(1, min(int(limit), 2000))),
            )
            return [trade_row(row) for row in cur.fetchall()]
        finally:
            cur.close()

    def trade_dates(self, market: str) -> list[str]:
        """Return market-local dates containing at least one paper trade."""
        zone = "America/New_York" if str(market).upper() == "US" else "Asia/Seoul"
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT DISTINCT ((ts AT TIME ZONE %s)::date)::text
                FROM paper_trades
                WHERE account_id = %s
                ORDER BY 1 DESC
                """,
                (zone, self.account_id),
            )
            return [str(row[0]) for row in cur.fetchall() if row and row[0]]
        finally:
            cur.close()

    def latest_snapshot(self) -> dict[str, Any] | None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT ts, cash, equity, position_value, unrealized_pnl, open_positions, top_candidate
                FROM paper_equity_snapshots
                WHERE account_id = %s
                ORDER BY id DESC
                LIMIT 1
                """,
                (self.account_id,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            return {
                "time": row[0].isoformat(),
                "cash": decimal_value(row[1]),
                "equity": decimal_value(row[2]),
                "position_value": decimal_value(row[3]),
                "unrealized_pnl": decimal_value(row[4]),
                "open_positions": int(row[5]),
                "top_candidate": row[6],
            }
        finally:
            cur.close()

    def daily_start_equity(self, reference: datetime, market: str) -> Decimal | None:
        """Return the first executable-session equity snapshot for the local day."""
        zone = KST if str(market).upper() == "KR" else ET
        local = reference.astimezone(zone)
        start = local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
        end = (local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).astimezone(KST)
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT equity
                   FROM paper_equity_snapshots
                   WHERE account_id=%s AND ts >= %s AND ts < %s
                   ORDER BY ts,id
                   LIMIT 1""",
                (self.account_id, start, end),
            )
            row = cur.fetchone()
            return Decimal(str(row[0])) if row and row[0] is not None else None
        finally:
            cur.close()

    def latest_broker_cash(
        self,
        market: str,
        reference: datetime | None = None,
        max_age: timedelta = timedelta(days=3),
    ) -> Decimal | None:
        """Return recent broker cash so concentrated sizing cannot exceed the real mock balance."""
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT cash,ts
                   FROM kiwoom_broker_equity_snapshots
                   WHERE market=%s AND account_id=''
                   ORDER BY ts DESC,id DESC
                   LIMIT 1""",
                (str(market or "").upper(),),
            )
            row = cur.fetchone()
            if not row or row[0] is None or row[1] is None:
                return None
            observed_at = row[1]
            if observed_at.tzinfo is None:
                observed_at = observed_at.replace(tzinfo=KST)
            current = reference or now()
            if current - observed_at.astimezone(KST) > max_age:
                return None
            return max(Decimal("0"), Decimal(str(row[0])))
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return None
        finally:
            cur.close()

    def buy(self, candidate: Candidate, cash: Decimal, reason: str, notional_budget: Decimal | None = None) -> bool:
        budget = notional_budget if notional_budget is not None else cash
        spendable_cash = cash * (Decimal("1") - CASH_RESERVE_FRACTION)
        financing_preference = str(candidate.metrics.get("financing_preference") or "cash").lower()
        financing_enabled = financing_preference in {"margin", "credit", "credit-or-margin"}
        available_notional = budget if financing_enabled else min(budget, spendable_cash)
        notional = max(Decimal("0"), available_notional).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
        if notional < MIN_TRADE_NOTIONAL:
            return False
        execution_price = paper_execution_price(candidate.symbol, candidate.last, "BUY")
        commission_rate = paper_commission_rate(candidate.symbol)
        unit_cost = execution_price * (Decimal("1") + commission_rate)
        quantity_step = paper_quantity_step(candidate.symbol)
        qty = (notional / unit_cost).quantize(quantity_step, rounding=ROUND_DOWN)
        if qty <= 0:
            return False
        actual_notional = (qty * execution_price).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
        commission = (actual_notional * commission_rate).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
        total_cost = actual_notional + commission
        cash_after = cash - total_cost
        cost_basis = (total_cost / qty).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
        ts = now()
        trade_metrics = {
            **candidate.metrics,
            "cost_model": "paper-v1",
            "quote_price": candidate.last,
            "execution_price": execution_price,
            "commission": commission,
            "slippage_cost": ((execution_price - candidate.last) * qty).quantize(Decimal("0.000001"), rounding=ROUND_DOWN),
            "cost_basis": cost_basis,
        }
        snapshot = json.dumps(trade_metrics, default=str)
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO paper_positions
                    (account_id, symbol, exchange, qty, avg_entry, highest_price, opened_at, updated_at, strategy_snapshot)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (account_id, symbol) DO UPDATE
                SET qty = paper_positions.qty + EXCLUDED.qty,
                    avg_entry = (
                        paper_positions.avg_entry * paper_positions.qty
                        + EXCLUDED.avg_entry * EXCLUDED.qty
                    ) / (paper_positions.qty + EXCLUDED.qty),
                    highest_price = GREATEST(paper_positions.highest_price, EXCLUDED.highest_price),
                    updated_at = EXCLUDED.updated_at,
                    strategy_snapshot = paper_positions.strategy_snapshot || EXCLUDED.strategy_snapshot
                """,
                (self.account_id, candidate.symbol, candidate.exchange, qty, cost_basis, execution_price, ts, ts, snapshot),
            )
            cur.execute(
                """
                UPDATE paper_accounts
                SET cash = %s, updated_at = %s
                WHERE account_id = %s
                """,
                (cash_after, ts, self.account_id),
            )
            self.insert_trade(
                "BUY",
                candidate.symbol,
                candidate.exchange,
                qty,
                execution_price,
                actual_notional,
                cash_after,
                None,
                reason,
                trade_metrics,
            )
        finally:
            cur.close()
        return True

    def update_position_metadata(self, symbol: str, updates: dict[str, Any]) -> None:
        if not updates:
            return
        cur = self.conn.cursor()
        try:
            cur.execute(
                """UPDATE paper_positions
                   SET strategy_snapshot = strategy_snapshot || %s::jsonb, updated_at = %s
                   WHERE account_id = %s AND symbol = %s""",
                (json.dumps(updates, default=str), now(), self.account_id, symbol),
            )
        finally:
            cur.close()

    def has_active_exit_request(self, symbol: str, market: str) -> bool:
        """Return whether the broker executor already owns an exit intent.

        A paper SELL removes the local position immediately, while the broker
        order may remain in flight for a few polling cycles.  Without this
        guard the next engine pass can rebuild the position from the broker
        snapshot and emit a second stop/manual SELL for the same shares.
        """
        is_us = str(market).upper() == "US"
        table = "kiwoom_us_mock_order_ledger" if is_us else "kiwoom_mock_order_ledger"
        cur = self.conn.cursor()
        try:
            handoff_cutoff = now() - timedelta(minutes=5)
            visibility_cutoff = now() - timedelta(
                seconds=float_env("PAPER_BROKER_POSITION_VISIBILITY_GRACE_SECONDS", 180.0, 30.0)
            )
            session_start = market_day_start(now(), market)
            if is_us:
                # A 1903 instrument/venue rejection must not be turned into a
                # new local SELL every engine cycle.  The broker executor will
                # retry after the exchange mapping/cooldown is refreshed.
                cutoff = now() - timedelta(
                    minutes=data_collection_minutes("PAPER_BROKER_ENTRY_FAILURE_COOLDOWN_MINUTES", 30)
                )
                cur.execute(
                    f"""SELECT 1
                        FROM paper_trades t
                        LEFT JOIN {table} k ON k.paper_trade_id = t.id
                        WHERE t.account_id = %s
                          AND t.symbol = %s
                          AND t.side = 'SELL'
                          AND (
                              (k.paper_trade_id IS NULL AND t.ts >= %s)
                              OR (
                                  k.status IN ('PENDING','SUBMITTED','PARTIAL','UNKNOWN')
                                  AND k.created_at >= %s
                              )
                              OR (
                                  k.status IN ('FILLED','PARTIAL')
                                  AND k.updated_at >= %s
                                  AND (
                                      NOT EXISTS (
                                          SELECT 1 FROM paper_positions p
                                          WHERE p.account_id=t.account_id AND p.symbol=t.symbol
                                      )
                                      OR t.ts >= (
                                          SELECT p.opened_at FROM paper_positions p
                                          WHERE p.account_id=t.account_id AND p.symbol=t.symbol
                                      )
                                  )
                              )
                              OR (
                                  k.status = 'REJECTED'
                                  AND k.updated_at >= %s
                                  AND (
                                      k.error ILIKE '%%1903%%'
                                      OR k.error ILIKE '%%unable to resolve US exchange%%'
                                  )
                              )
                          )
                        LIMIT 1""",
                    (
                        self.account_id,
                        symbol,
                        handoff_cutoff,
                        session_start,
                        visibility_cutoff,
                        cutoff,
                    ),
                )
            else:
                cutoff = now() - timedelta(
                    minutes=data_collection_minutes("PAPER_BROKER_ENTRY_FAILURE_COOLDOWN_MINUTES", 30)
                )
                cur.execute(
                    f"""SELECT 1
                        FROM paper_trades t
                        LEFT JOIN {table} k ON k.paper_trade_id = t.id
                        WHERE t.account_id = %s
                          AND t.symbol = %s
                          AND t.side = 'SELL'
                          AND (
                              (k.paper_trade_id IS NULL AND t.ts >= %s)
                              OR (
                                  k.status IN ('PENDING','SUBMITTED','PARTIAL','UNKNOWN')
                                  AND k.created_at >= %s
                              )
                              OR (
                                  k.status IN ('FILLED','PARTIAL')
                                  AND k.updated_at >= %s
                                  AND (
                                      NOT EXISTS (
                                          SELECT 1 FROM paper_positions p
                                          WHERE p.account_id=t.account_id AND p.symbol=t.symbol
                                      )
                                      OR t.ts >= (
                                          SELECT p.opened_at FROM paper_positions p
                                          WHERE p.account_id=t.account_id AND p.symbol=t.symbol
                                      )
                                  )
                              )
                              OR (
                                  k.status = 'REJECTED'
                                  AND k.updated_at >= %s
                                  AND k.error ILIKE '%%800033%%'
                              )
                          )
                        LIMIT 1""",
                    (
                        self.account_id,
                        symbol,
                        handoff_cutoff,
                        session_start,
                        visibility_cutoff,
                        cutoff,
                    ),
                )
            return cur.fetchone() is not None
        except Exception:
            # The broker ledger is created by the corresponding executor and
            # may not exist during first-run/test bootstrap.  A missing ledger
            # must not disable local paper risk management.
            try:
                self.conn.rollback()
            except Exception:
                pass
            return False
        finally:
            cur.close()

    def sell(
        self,
        position: dict[str, Any],
        price: Decimal,
        qty: Decimal,
        reason: str,
        metrics: dict[str, Any],
        *,
        restriction_exempt: bool = False,
    ) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute("BEGIN")
            cur.execute(
                """
                SELECT symbol, exchange, qty, avg_entry
                FROM paper_positions
                WHERE account_id = %s AND symbol = %s
                FOR UPDATE
                """,
                (self.account_id, position["symbol"]),
            )
            current = cur.fetchone()
            if current is None:
                cur.execute("ROLLBACK")
                return

            symbol = str(current[0])
            exchange = str(current[1])
            held_qty = Decimal(str(current[2]))
            avg_entry = Decimal(str(current[3]))
            requested_qty = min(qty, held_qty)
            if symbol.endswith((".KS", ".KQ")) and requested_qty < held_qty:
                sell_qty = requested_qty.quantize(Decimal("1"), rounding=ROUND_DOWN)
            else:
                sell_qty = requested_qty.quantize(Decimal("0.00000001"), rounding=ROUND_DOWN)
            if sell_qty <= 0:
                cur.execute("ROLLBACK")
                return

            cur.execute("SELECT cash FROM paper_accounts WHERE account_id = %s FOR UPDATE", (self.account_id,))
            account_row = cur.fetchone()
            if account_row is None:
                raise RuntimeError(f"paper account is not initialized: {self.account_id}")
            cash = Decimal(str(account_row[0]))
            execution_price = paper_execution_price(symbol, price, "SELL")
            notional = (sell_qty * execution_price).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
            commission = (notional * paper_commission_rate(symbol)).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
            tax_metadata = {
                **(position.get("strategy_snapshot") or {}),
                **metrics,
            }
            transaction_tax = (notional * paper_sell_tax_rate(symbol, tax_metadata)).quantize(
                Decimal("0.000001"), rounding=ROUND_DOWN
            )
            net_proceeds = notional - commission - transaction_tax
            pnl = (net_proceeds - (avg_entry * sell_qty)).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
            cash_after = cash + net_proceeds
            remaining_qty = (held_qty - sell_qty).quantize(Decimal("0.00000001"), rounding=ROUND_DOWN)
            ts = now()

            if remaining_qty <= Decimal("0.00000001"):
                cur.execute("DELETE FROM paper_positions WHERE account_id = %s AND symbol = %s", (self.account_id, symbol))
            else:
                cur.execute(
                    """
                    UPDATE paper_positions
                    SET qty = %s, updated_at = %s
                    WHERE account_id = %s AND symbol = %s
                    """,
                    (remaining_qty, ts, self.account_id, symbol),
                )
            cur.execute(
                """
                UPDATE paper_accounts
                SET cash = %s, realized_pnl = realized_pnl + %s, updated_at = %s
                WHERE account_id = %s
                """,
                (cash_after, pnl, ts, self.account_id),
            )
            cur.execute(
                """
                INSERT INTO paper_trades
                    (account_id, ts, side, symbol, exchange, qty, price, notional, cash_after, realized_pnl, reason, restriction_exempt, strategy_snapshot)
                VALUES (%s, %s, 'SELL', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                """,
                (
                    self.account_id,
                    ts,
                    symbol,
                    exchange,
                    sell_qty,
                    execution_price,
                    notional,
                    cash_after,
                    pnl,
                    reason,
                    restriction_exempt,
                    json.dumps(
                        {
                            # Keep the entry snapshot on every exit.  Besides
                            # strategy attribution it contains the broker's
                            # resolved exchange, which the Kiwoom executor
                            # needs for manual and protective market sells.
                            **tax_metadata,
                            "cost_model": "paper-v1",
                            "entry_price": avg_entry,
                            "exit_price": execution_price,
                            "quote_price": price,
                            "commission": commission,
                            "transaction_tax": transaction_tax,
                            "slippage_cost": ((price - execution_price) * sell_qty).quantize(
                                Decimal("0.000001"), rounding=ROUND_DOWN
                            ),
                            "net_proceeds": net_proceeds,
                        },
                        default=str,
                    ),
                ),
            )
            cur.execute("COMMIT")
        except Exception:
            try:
                cur.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            cur.close()

    def update_highest(self, position: dict[str, Any], price: Decimal) -> None:
        if price <= Decimal(str(position["highest_price"])):
            return
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                UPDATE paper_positions
                SET highest_price = %s, updated_at = %s
                WHERE account_id = %s AND symbol = %s
                """,
                (price, now(), self.account_id, position["symbol"]),
            )
        finally:
            cur.close()

    def daily_realized_pnl(self, reference: datetime, market: str) -> Decimal:
        zone = KST if market == "KR" else ET
        local = reference.astimezone(zone)
        start = local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
        end = (local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).astimezone(KST)
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT COALESCE(SUM(realized_pnl), 0) FROM paper_trades
                   WHERE account_id = %s AND side = 'SELL' AND ts >= %s AND ts < %s
                     AND NOT restriction_exempt""",
                (self.account_id, start, end),
            )
            return Decimal(str(cur.fetchone()[0] or 0))
        finally:
            cur.close()

    def recent_stop_pause_until(
        self,
        reference: datetime,
        window_minutes: int = 30,
        pause_minutes: int = 30,
    ) -> datetime | None:
        """Rebuild the strategy stop-cluster pause from durable trade history."""
        cutoff = reference - timedelta(minutes=window_minutes + pause_minutes)
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT ts FROM paper_trades
                   WHERE account_id = %s AND side = 'SELL' AND ts >= %s AND ts <= %s
                     AND reason LIKE %s AND NOT restriction_exempt
                   ORDER BY ts""",
                (self.account_id, cutoff, reference, "stop-loss -%"),
            )
            events = [row[0] for row in cur.fetchall()]
        finally:
            cur.close()
        return stop_cluster_pause_until(events, reference, window_minutes, pause_minutes)

    def market_daily_loss_halt(
        self,
        reference: datetime,
        market: str,
        ignored_account_ids: set[str] | None = None,
    ) -> bool:
        zone = KST if market == "KR" else ET
        local = reference.astimezone(zone)
        start = local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
        end = (local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).astimezone(KST)
        cur = self.conn.cursor()
        try:
            pattern = "kr-paper-%" if market == "KR" else "paper-%"
            ignored = sorted(ignored_account_ids or set())
            cur.execute(
                """SELECT
                     COALESCE((SELECT SUM(t.realized_pnl) FROM paper_trades t JOIN paper_accounts a ON a.account_id=t.account_id
                               WHERE a.market=%s AND a.account_id LIKE %s AND t.side='SELL' AND t.ts >= %s AND t.ts < %s
                                 AND NOT t.restriction_exempt AND NOT (t.account_id = ANY(%s))), 0),
                     COALESCE((SELECT SUM(a.starting_cash) FROM paper_accounts a
                               WHERE a.market=%s AND a.account_id LIKE %s AND NOT (a.account_id = ANY(%s))), 0)""",
                (market, pattern, start, end, ignored, market, pattern, ignored),
            )
            pnl, capital = cur.fetchone()
            return Decimal(str(pnl or 0)) <= -(Decimal(str(capital or 0)) * MARKET_DAILY_LOSS_PCT)
        finally:
            cur.close()

    def broker_daily_equity_loss_halt(self, reference: datetime, market: str) -> bool:
        """Latch the market halt after authoritative broker equity breaches its daily limit."""
        market_code = str(market).upper()
        limit = decimal_env(f"PAPER_{market_code}_BROKER_DAILY_LOSS_LIMIT_PCT", "0")
        if limit <= 0:
            return False
        zone = KST if market_code == "KR" else ET
        local = reference.astimezone(zone)
        start = local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
        end = (local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).astimezone(KST)
        cur = self.conn.cursor()
        try:
            cur.execute(
                """WITH first_point AS (
                       SELECT equity
                       FROM kiwoom_broker_equity_snapshots
                       WHERE market=%s AND account_id='' AND ts >= %s AND ts < %s
                       ORDER BY ts,id
                       LIMIT 1
                   )
                   SELECT f.equity, MIN(s.equity), MAX(s.ts)
                   FROM first_point f
                   JOIN kiwoom_broker_equity_snapshots s
                     ON s.market=%s AND s.account_id='' AND s.ts >= %s AND s.ts < %s
                   GROUP BY f.equity""",
                (market_code, start, end, market_code, start, end),
            )
            row = cur.fetchone()
            if not row or row[0] is None or row[1] is None or row[2] is None:
                return False
            baseline = Decimal(str(row[0]))
            minimum = Decimal(str(row[1]))
            latest_at = row[2]
            if baseline <= 0 or reference - latest_at > timedelta(minutes=5):
                return False
            return minimum <= baseline * (Decimal("1") - limit)
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return False
        finally:
            cur.close()

    def insert_trade(
        self,
        side: str,
        symbol: str,
        exchange: str,
        qty: Decimal,
        price: Decimal,
        notional: Decimal,
        cash_after: Decimal,
        realized_pnl: Decimal | None,
        reason: str,
        metrics: dict[str, Any],
    ) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO paper_trades
                    (account_id, ts, side, symbol, exchange, qty, price, notional, cash_after, realized_pnl, reason, strategy_snapshot)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                """,
                (self.account_id, now(), side, symbol, exchange, qty, price, notional, cash_after, realized_pnl, reason, json.dumps(metrics, default=str)),
            )
        finally:
            cur.close()

    def snapshot(self, latest: dict[str, Decimal], top: Candidate | None, *, persist: bool = True) -> dict[str, Any]:
        account = self.account()
        positions = self.open_positions()
        cash = Decimal(str(account["cash"]))
        position_value = Decimal("0")
        unrealized = Decimal("0")
        for position in positions:
            price = latest.get(position["symbol"], Decimal(str(position["avg_entry"])))
            qty = Decimal(str(position["qty"]))
            value = qty * price
            position_value += value
            unrealized += (price - Decimal(str(position["avg_entry"]))) * qty
        equity = cash + position_value
        top_payload = top.metrics if top else None
        snapshot_time = now()
        snapshot_payload = {
            "time": snapshot_time.isoformat(),
            "cash": decimal_value(cash),
            "equity": decimal_value(equity.quantize(Decimal("0.000001"), rounding=ROUND_DOWN)),
            "position_value": decimal_value(position_value.quantize(Decimal("0.000001"), rounding=ROUND_DOWN)),
            "unrealized_pnl": decimal_value(unrealized.quantize(Decimal("0.000001"), rounding=ROUND_DOWN)),
            "open_positions": len(positions),
            "top_candidate": top_payload,
        }
        if persist:
            cur = self.conn.cursor()
            try:
                cur.execute(
                    """
                    INSERT INTO paper_equity_snapshots
                        (account_id, ts, cash, equity, position_value, unrealized_pnl, open_positions, top_candidate)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                    """,
                    (
                        self.account_id,
                        snapshot_time,
                        cash,
                        equity.quantize(Decimal("0.000001"), rounding=ROUND_DOWN),
                        position_value.quantize(Decimal("0.000001"), rounding=ROUND_DOWN),
                        unrealized.quantize(Decimal("0.000001"), rounding=ROUND_DOWN),
                        len(positions),
                        json.dumps(top_payload, default=str) if top_payload else None,
                    ),
                )
            finally:
                cur.close()
        payload = paper_status_payload(self)
        payload["snapshot"] = snapshot_payload
        return payload


def run_once(store: PaperStore, sink: PostgresSink, symbols: list[str], strategy: StrategyConfig | None = None) -> dict[str, Any]:
    strategy = strategy or StrategyConfig(account_id=store.account_id, name="scalp-fast")
    effective_max_positions = strategy.max_positions
    if strategy.market == "KR" and kr_financing_enabled(strategy):
        # One unsettled leveraged sleeve per strategy prevents a local paper
        # stop from opening a second position while the broker sell is still
        # waiting for the preceding buy to become sellable.
        effective_max_positions = min(effective_max_positions, 1)
    current_time = now()
    resolved_symbols = filter_symbols_for_market(resolve_symbols(sink, symbols, strategy), strategy.market)
    universe_symbols = {parse_symbol_item(item)[0] for item in resolved_symbols}
    positions = store.open_positions()
    price_symbols = sorted(universe_symbols | {position["symbol"] for position in positions})
    latest_ticks = sink.latest_ticks(price_symbols)
    latest_tick_by_symbol = {str(row["symbol"]): row for row in latest_ticks if row.get("symbol")}
    latest_prices = {row["symbol"]: Decimal(str(row["price"])) for row in latest_ticks if row.get("price") is not None}
    realtime_feed = korea_realtime_feed_status(current_time) if strategy.market == "KR" else {
        "required": False,
        "ready": True,
        "state": "not_required",
    }
    entry_prices = latest_prices
    managed_prices = latest_prices
    stop_prices = latest_prices
    if strategy.market == "KR" and realtime_feed.get("required"):
        entry_age_limit = float_env("PAPER_KR_ENTRY_MAX_TICK_AGE_SECONDS", 5.0)
        position_age_limit = float_env("PAPER_KR_POSITION_MAX_TICK_AGE_SECONDS", 10.0)
        # A delayed tick must not drive entries, trailing, or rebalancing, but
        # a stop-loss needs a slightly wider emergency window.  Otherwise a
        # quote that arrives 10–30 seconds late can be below the hard stop and
        # still leave the position unmanaged indefinitely.
        stop_age_limit = max(
            position_age_limit,
            float_env("PAPER_KR_STOP_MAX_TICK_AGE_SECONDS", 30.0),
        )
        if realtime_feed.get("ready"):
            entry_prices = {
                symbol: price
                for symbol, price in latest_prices.items()
                if tick_is_fresh(latest_tick_by_symbol.get(symbol, {}), entry_age_limit, current_time)
            }
            managed_prices = {
                symbol: price
                for symbol, price in latest_prices.items()
                if tick_is_fresh(latest_tick_by_symbol.get(symbol, {}), position_age_limit, current_time)
            }
            stop_prices = {
                symbol: price
                for symbol, price in latest_prices.items()
                if tick_is_fresh(latest_tick_by_symbol.get(symbol, {}), stop_age_limit, current_time)
            }
        else:
            entry_prices = {}
            managed_prices = {}
            stop_prices = {}
    latest_names = {
        str(row["symbol"]): str(row.get("name") or "").strip()
        for row in latest_ticks
        if row.get("symbol")
    }
    for position in positions:
        if symbol_matches_market(position["symbol"], strategy.market):
            continue
        price = latest_prices.get(position["symbol"])
        if price is None:
            continue
        qty = Decimal(str(position["qty"]))
        store.sell(
            position,
            price,
            qty,
            f"{strategy.name}: market-universe correction",
            strategy_metrics({}, strategy),
        )
    positions = store.open_positions()
    candidates = rank_candidates(sink, resolved_symbols, strategy.market)
    for candidate in candidates:
        instrument_name = latest_names.get(candidate.symbol, "")
        if instrument_name:
            candidate.metrics.setdefault("instrument_name", instrument_name)
    top = candidates[0] if candidates else None
    korea_index_context = fetch_korea_index_context() if strategy.market == "KR" else None
    kr_regime = korea_market_regime(candidates, korea_index_context) if strategy.market == "KR" else "n/a"
    market_context = effective_market_context(
        candidates,
        strategy.market,
        current_time,
        korea_index_context,
    )
    market_context["realtime_feed"] = realtime_feed
    market_context["fresh_entry_symbols"] = len(entry_prices)
    market_context["fresh_position_symbols"] = len(managed_prices)
    market_context["fresh_stop_symbols"] = len(stop_prices)
    defensive_market = market_context["direction"] == "bearish"
    if strategy.market == "KR" and kr_regime in {"bearish", "bullish"}:
        for position in positions:
            # A user-requested entry must not be undone by the strategy on
            # the first cycle after the broker fill.  The hard stop and the
            # mandatory close are still evaluated by the normal risk loop.
            if manual_exit_lock_active(position, current_time):
                continue
            if not korea_regime_position_incompatible(position["symbol"], kr_regime):
                continue
            price = managed_prices.get(position["symbol"])
            if price is None:
                continue
            store.sell(
                position,
                price,
                Decimal(str(position["qty"])),
                f"{strategy.name}: {kr_regime} regime directional rotation",
                strategy_metrics({"market_regime": kr_regime}, strategy),
            )
        positions = store.open_positions()
    if paper_liquidation_required(current_time, strategy):
        for position in positions:
            if us_overnight_hold_enabled(position["symbol"], strategy):
                # Overnight positions bypass only the routine close.  A hard
                # stop remains effective at the close boundary so the new
                # policy cannot turn into an unconditional hold.
                price = latest_prices.get(position["symbol"])
                if price is not None and hard_stop_triggered(position, price, strategy):
                    stop_loss_pct = position_stop_loss_pct(position, strategy)
                    metrics = strategy_metrics(
                        next(
                            (candidate.metrics for candidate in candidates if candidate.symbol == position["symbol"]),
                            {},
                        ),
                        strategy,
                    )
                    store.sell(
                        position,
                        price,
                        Decimal(str(position["qty"])),
                        f"stop-loss -{stop_loss_pct * 100}% before overnight hold",
                        metrics,
                    )
                continue
            if strategy.market == "US" and store.has_active_exit_request(position["symbol"], strategy.market):
                continue
            price = latest_prices.get(position["symbol"])
            if price is None:
                continue
            store.update_highest(position, price)
            qty = Decimal(str(position["qty"]))
            metrics = strategy_metrics(
                next((candidate.metrics for candidate in candidates if candidate.symbol == position["symbol"]), {}),
                strategy,
            )
            close_time = "15:20 KST" if strategy.market == "KR" else "15:50 ET"
            order_type = "market" if strategy.market == "KR" else "close"
            store.sell(position, price, qty, f"{strategy.name}: mandatory {order_type} close {close_time}", metrics)
        status = store.snapshot(latest_prices, top, persist=paper_snapshot_allowed(current_time, strategy))
        status["market_context"] = market_context
        return status
    if not paper_trading_allowed(current_time, strategy):
        for position in positions:
            price = latest_prices.get(position["symbol"])
            if price is not None:
                store.update_highest(position, price)
        status = store.snapshot(latest_prices, top, persist=False)
        status["market_context"] = market_context
        return status
    ignored_collection_accounts = configured_collection_account_ids()
    daily_halt = strategy_equity_loss_halt(
        store,
        strategy,
        current_time,
        positions,
        latest_prices,
    ) or conservative_daily_loss_halt(store, strategy, current_time) or (
        not daily_halts_disabled(current_time, strategy)
        and (
            store.broker_daily_equity_loss_halt(current_time, strategy.market)
            or store.market_daily_loss_halt(current_time, strategy.market, ignored_collection_accounts)
        )
    )
    market_context["daily_loss_halt"] = daily_halt
    entry_pause_until: datetime | None = None
    if (
        strategy.market == "US"
        and not paper_data_collection_mode(strategy)
        and not automatic_strategy_halts_disabled(current_time, strategy)
    ):
        stop_window_minutes = data_collection_minutes("PAPER_US_STRATEGY_STOP_WINDOW_MINUTES", 30)
        stop_pause_minutes = data_collection_minutes("PAPER_US_STRATEGY_PAUSE_MINUTES", 30)
        persisted_pause = store.recent_stop_pause_until(
            current_time,
            stop_window_minutes,
            stop_pause_minutes,
        )
        state = stop_guard_state(strategy.account_id)
        memory_pause = state.get("pause_until")
        entry_pause_until = max(
            (value for value in (persisted_pause, memory_pause) if value is not None),
            default=None,
        )
        state["pause_until"] = entry_pause_until
    entry_pause_active = entry_pause_until is not None and current_time < entry_pause_until
    market_context["entry_pause_until"] = entry_pause_until.isoformat() if entry_pause_active else None
    market_context["entry_pause_reason"] = "recent_stop_cluster" if entry_pause_active else None
    if paper_data_collection_mode(strategy):
        # Treat every strategy account as an independent experiment. In-memory
        # stop/exit guards still prevent the same strategy from churning a
        # symbol during its configured short cooldown.
        symbols_held_by_other_strategies: set[str] = set()
        recently_exited_symbols: set[str] = set()
        recently_stopped_symbols: set[str] = set()
    else:
        symbols_held_by_other_strategies = expand_exclusive_symbols(
            store.other_strategy_symbols(strategy.market, ignored_collection_accounts)
        )
        recently_exited_symbols = expand_exclusive_symbols(
            store.recently_exited_market_symbols(
                strategy.market,
                reentry_cooldown_minutes(strategy),
                ignored_collection_accounts,
            )
        )
        recently_stopped_symbols = expand_exclusive_symbols(
            store.recently_stopped_market_symbols(
                strategy.market,
                stop_reentry_cooldown_minutes(strategy),
                ignored_collection_accounts,
            )
        )
    broker_failure_symbols = store.recent_broker_entry_failures(strategy.market, current_time)
    active_entry_symbols = store.active_broker_entry_symbols(strategy.market)
    daily_symbol_entry_limit_symbols = store.daily_symbol_entry_limit_symbols(
        strategy.market,
        {candidate.symbol for candidate in candidates},
        current_time,
    )
    broker_entry_limit_reached = store.broker_entry_limit_reached(strategy.market, current_time)
    remaining_entry_notional = store.broker_entry_notional_remaining(strategy.market, current_time)
    market_context["broker_entry_limit_reached"] = broker_entry_limit_reached
    market_context["daily_entry_notional_remaining"] = (
        float(remaining_entry_notional) if remaining_entry_notional is not None else None
    )
    market_context["daily_symbol_entry_limit_symbols"] = sorted(daily_symbol_entry_limit_symbols)
    market_context["recently_stopped_symbols"] = sorted(recently_stopped_symbols)
    if daily_halt:
        market_context["entry_gate_reason"] = "daily_loss_halt"
    elif broker_entry_limit_reached:
        market_context["entry_gate_reason"] = "daily_entry_notional_limit"
    opening_entry_symbols = {
        candidate.symbol
        for candidate in candidates
        if is_korea_opening_entry_candidate(candidate, strategy, market_context, current_time)
    }
    accelerated_inverse_symbols = {
        candidate.symbol
        for candidate in candidates
        if is_us_aggressive_inverse_candidate(candidate, strategy, market_context)
    }
    defensive_inverse_symbols = {
        candidate.symbol
        for candidate in candidates
        if is_korea_defensive_inverse_candidate(candidate, strategy, kr_regime)
    }
    directional_pair_mode = korea_directional_pair_mode(strategy)
    directional_pair_symbols = {
        candidate.symbol
        for candidate in candidates
        if is_korea_directional_pair_candidate(candidate, strategy, kr_regime, market_context)
    }
    if directional_pair_mode:
        market_context["directional_pair_side"] = korea_directional_side(kr_regime, market_context)
        market_context["directional_pair_candidates"] = sorted(directional_pair_symbols)
        defensive_market = market_context["directional_pair_side"] == "bearish"
    eligible_candidates = [
        candidate
        for candidate in candidates
        if (
            is_entry_candidate(candidate, strategy)
            or candidate.symbol in opening_entry_symbols
            or candidate.symbol in accelerated_inverse_symbols
            or candidate.symbol in defensive_inverse_symbols
            or candidate.symbol in directional_pair_symbols
        )
        and (not directional_pair_mode or candidate.symbol in directional_pair_symbols)
        and candidate.symbol not in symbols_held_by_other_strategies
        and candidate.symbol not in recently_exited_symbols
        and candidate.symbol not in recently_stopped_symbols
        and candidate.symbol not in broker_failure_symbols
        and candidate.symbol not in active_entry_symbols
        and candidate.symbol not in daily_symbol_entry_limit_symbols
        and candidate.symbol in entry_prices
        and (
            market_regime_allows_entry(strategy, kr_regime, candidate, market_context)
            or candidate.symbol in opening_entry_symbols
            or candidate.symbol in directional_pair_symbols
        )
        and market_direction_allows_entry(strategy, candidate, market_context)
        and market_entry_allowed(
            strategy.market,
            candidate.metrics,
            symbol=candidate.symbol,
            inverse_symbols=INVERSE_SYMBOLS,
            defensive_market=defensive_market,
            allow_low_price=paper_data_collection_mode(strategy),
            opening_override=(
                candidate.symbol in opening_entry_symbols
                or candidate.symbol in accelerated_inverse_symbols
            ),
            rebound_override=is_technical_rebound_candidate(candidate),
            provisional_override=(
                korea_provisional_up_candidate(candidate, strategy)
                or us_provisional_entry_allowed(candidate, strategy)
            ),
            max_momentum_5m_pct=(
                kr_entry_momentum_ceiling()
                if strategy.market == "KR"
                else (
                    us_aggressive_inverse_momentum_ceiling()
                    if candidate.symbol in accelerated_inverse_symbols
                    else None
                )
            ),
        )
        and not dart_blocks_entry(strategy.market, candidate.symbol, market_context)
        and not entry_blocked_by_stop_guard(strategy, candidate.symbol, current_time, candidate.metrics)
        and korea_rebound_confirmation_allowed(strategy, candidate, current_time, market_context)
        and automatic_instrument_entry_allowed(candidate, strategy)
    ]
    if strategy.market == "US":
        # A confirmed, high-score big-tech WATCH signal is the user's active
        # allocation preference and must not lose its slot to a lower-quality
        # generic momentum candidate.
        eligible_candidates.sort(
            key=lambda candidate: (
                1 if bigtech_watch_entry_enabled(candidate, strategy) else 0,
                *strategy_candidate_sort_key(candidate, strategy),
            ),
            reverse=True,
        )
    elif strategy.market == "KR":
        eligible_candidates.sort(
            key=lambda candidate: strategy_candidate_sort_key(candidate, strategy),
            reverse=True,
        )
    target_candidates = (
        exclusive_candidates(eligible_candidates)[:effective_max_positions]
        if not daily_halt and not entry_pause_active and not broker_entry_limit_reached
        else []
    )
    target_symbols = {candidate.symbol for candidate in target_candidates}
    if entry_pause_active:
        # A stop cluster pauses only new risk. Existing positions continue to
        # receive stop/profit/trailing management without forced rotation.
        target_symbols.update(position["symbol"] for position in positions)

    exited_symbols: set[str] = set()
    for position in positions:
        # A paper BUY creates a provisional local position before the broker
        # executor can confirm the fill. Do not trail, stop, rotate, or take
        # profit on that provisional quantity. Otherwise a fast price move can
        # emit repeated SELL intents while Kiwoom still reports no sellable
        # inventory. Risk management begins as soon as the BUY becomes FILLED.
        if position["symbol"] in active_entry_symbols:
            continue
        # Domestic market orders can also remain partially filled for several
        # polling cycles. The broker executor owns that open exit; keep every
        # strategy from emitting another exit (or reversing it) until Kiwoom
        # reports the first request terminal.
        if store.has_active_exit_request(position["symbol"], strategy.market):
            continue
        price = managed_prices.get(position["symbol"])
        if price is None:
            # Use only the hard stop on a delayed-but-bounded quote.  Do not
            # update highs, trail, take profit, or rotate on stale data.
            stop_price = stop_prices.get(position["symbol"])
            if stop_price is not None and hard_stop_triggered(position, stop_price, strategy):
                stop_loss_pct = position_stop_loss_pct(position, strategy)
                stale_metrics = strategy_metrics(
                    next(
                        (candidate.metrics for candidate in candidates if candidate.symbol == position["symbol"]),
                        {},
                    ),
                    strategy,
                )
                store.sell(
                    position,
                    stop_price,
                    Decimal(str(position["qty"])),
                    f"stop-loss -{stop_loss_pct * 100}% (delayed quote safeguard)",
                    stale_metrics,
                )
                record_stop_loss_guard(strategy, position["symbol"], now(), stale_metrics)
                exited_symbols.add(position["symbol"])
            continue
        store.update_highest(position, price)
        entry = Decimal(str(position["avg_entry"]))
        high = max(Decimal(str(position["highest_price"])), price)
        qty = Decimal(str(position["qty"]))
        candidate_metrics = strategy_metrics(next((candidate.metrics for candidate in candidates if candidate.symbol == position["symbol"]), {}), strategy)
        position_snapshot = position.get("strategy_snapshot") or {}
        stop_loss_pct = position_stop_loss_pct(position, strategy)
        high_gain = (high / entry) - Decimal("1") if entry else Decimal("0")
        overnight_hold = strategy.market == "US" and us_overnight_hold_enabled(
            position["symbol"], strategy
        )
        # An explicitly opted-in overnight symbol (currently TSLA) may still
        # realize a genuine gain, but must not be converted into a loss by a
        # give-back/trailing rule. The prior trailing branch could arm on an
        # earlier high and then sell below entry, defeating the user's
        # "profit-take or hold overnight" instruction.
        overnight_loss_exit_blocked = overnight_hold and price <= entry
        protected_net_lock_pct = protect_net_lock_pct(strategy)
        take_profit_pct = effective_take_profit_pct(position, strategy)
        if hard_stop_triggered(position, price, strategy):
            # A breached hard stop must take precedence over rotation and
            # profit-protection exits so the order is classified correctly
            # and the stop-loss re-entry guard is always recorded.
            store.sell(position, price, qty, f"stop-loss -{stop_loss_pct * 100}%", candidate_metrics)
            record_stop_loss_guard(strategy, position["symbol"], now(), candidate_metrics)
            exited_symbols.add(position["symbol"])
        elif manual_exit_lock_active(position, current_time):
            # During the brief manual-intent handoff window only a hard stop
            # (above) or the mandatory end-of-session liquidation may exit.
            continue
        elif (
            strategy.market == "KR"
            and not position_is_rising(candidate_metrics)
            and holding_minutes(position) >= stagnant_min_hold_minutes(strategy, position)
        ):
            store.sell(position, price, qty, f"{strategy.name}: stagnant rotation", candidate_metrics)
            record_exit_cooldown(strategy, position["symbol"], now())
            exited_symbols.add(position["symbol"])
        elif strategy.market == "US" and not bool(position_snapshot.get("broker_reconciled")):
            # Profit and rotation rules must use Kiwoom's confirmed fill
            # basis. The hard stop above remains available during handoff.
            continue
        elif not overnight_loss_exit_blocked and profit_protect_triggered(position, strategy, price, high_gain):
            estimated_net = estimated_exit_net_return(position, strategy, price)
            reason = (
                f"{strategy.name}: cost-aware protect-stop net +{protected_net_lock_pct * 100}%"
                if estimated_net >= protected_net_lock_pct
                else f"{strategy.name}: post-profit defensive exit net {estimated_net * 100:+.3f}%"
            )
            store.sell(
                position,
                price,
                qty,
                reason,
                candidate_metrics,
            )
            record_exit_cooldown(strategy, position["symbol"], now())
            exited_symbols.add(position["symbol"])
        elif (
            not overnight_loss_exit_blocked
            and strategy.trail_trigger_pct is not None
            and high_gain >= strategy.trail_trigger_pct
            and price <= high * (Decimal("1") - strategy.trailing_stop_pct)
        ):
            store.sell(position, price, qty, f"{strategy.name}: trend-trailing -{strategy.trailing_stop_pct * 100}%", candidate_metrics)
            record_exit_cooldown(strategy, position["symbol"], now())
            exited_symbols.add(position["symbol"])
        elif (
            not overnight_loss_exit_blocked
            and take_profit_pct is not None
            and price <= high * (Decimal("1") - strategy.trailing_stop_pct)
            and high > entry * (Decimal("1") + take_profit_pct)
        ):
            store.sell(position, price, qty, f"{strategy.name}: trailing-stop -{strategy.trailing_stop_pct * 100}%", candidate_metrics)
            record_exit_cooldown(strategy, position["symbol"], now())
            exited_symbols.add(position["symbol"])
        elif (
            take_profit_pct is not None
            and not position_snapshot.get("partial_profit_taken")
            and price >= entry * (Decimal("1") + take_profit_pct)
            and qty * price > Decimal("20")
        ):
            sell_qty = partial_take_profit_quantity(position["symbol"], qty)
            if sell_qty < qty and sell_qty * price < MIN_TRADE_NOTIONAL:
                sell_qty = qty
            is_partial = sell_qty < qty
            fraction_pct = (sell_qty / qty * Decimal("100")).quantize(Decimal("0.1"))
            applied_take_profit_pct = take_profit_pct or Decimal("0")
            reason = (
                f"{strategy.name}: partial take-profit {fraction_pct}% +{applied_take_profit_pct * 100}%"
                if is_partial
                else f"{strategy.name}: take-profit +{applied_take_profit_pct * 100}%"
            )
            store.sell(position, price, sell_qty, reason, candidate_metrics)
            if is_partial:
                store.update_position_metadata(
                    position["symbol"],
                    {
                        "partial_profit_taken": True,
                        "partial_profit_at": now().isoformat(),
                        "partial_profit_price": price,
                        "partial_profit_qty": sell_qty,
                        "pre_partial_notional": qty * price,
                        "continuation_add_done": False,
                    },
                )
            else:
                record_exit_cooldown(strategy, position["symbol"], now())
                exited_symbols.add(position["symbol"])
        elif (
            not position_snapshot.get("manual_concentrated_position")
            and max_holding_elapsed(position, strategy)
            and (not strategy.rebalance_only_when_faded or not position_is_rising(candidate_metrics))
        ):
            store.sell(position, price, qty, f"{strategy.name}: max-hold {strategy.max_hold_minutes}m", candidate_metrics)
            record_exit_cooldown(strategy, position["symbol"], now())
            exited_symbols.add(position["symbol"])

    positions = store.open_positions()
    if not daily_halt and not entry_pause_active and not broker_entry_limit_reached:
        account = store.account()
        equity = paper_equity(account, positions, latest_prices)
        candidate_by_symbol = {candidate.symbol: candidate for candidate in candidates}
        for position in positions:
            symbol = position["symbol"]
            if symbol in active_entry_symbols:
                continue
            # Never pyramid back into a symbol while a partial/open SELL is
            # still owned by the broker. This was able to create a continuation
            # BUY against a not-yet-final domestic partial take-profit order.
            if store.has_active_exit_request(symbol, strategy.market):
                continue
            price = managed_prices.get(symbol)
            candidate = candidate_by_symbol.get(symbol)
            if price is None or not continuation_add_allowed(position, candidate, price):
                continue
            if candidate is None or not market_direction_allows_entry(strategy, candidate, market_context):
                continue
            if dart_blocks_entry(strategy.market, symbol, market_context):
                continue
            if not market_entry_allowed(
                strategy.market,
                candidate.metrics,
                symbol=symbol,
                inverse_symbols=INVERSE_SYMBOLS,
                defensive_market=defensive_market,
                allow_low_price=paper_data_collection_mode(strategy),
            ):
                continue
            snapshot = position.get("strategy_snapshot") or {}
            original_notional = Decimal(str(snapshot.get("pre_partial_notional") or 0))
            current_cap = (
                original_notional
                if snapshot.get("manual_concentrated_position") and original_notional > 0
                else target_notional_for_symbol(symbol, equity, strategy)
            )
            restore_target = min(original_notional, current_cap) if original_notional > 0 else current_cap
            current_value = Decimal(str(position["qty"])) * price
            add_notional = max(Decimal("0"), restore_target - current_value)
            account = store.account()
            cash = Decimal(str(account["cash"]))
            add_notional = cap_automatic_order_notional(add_notional, strategy.market, cash)
            if remaining_entry_notional is not None:
                add_notional = min(add_notional, remaining_entry_notional)
            if add_notional < MIN_TRADE_NOTIONAL:
                continue
            continuation_metrics = strategy_metrics(
                {
                    **snapshot,
                    **candidate.metrics,
                    "partial_profit_taken": True,
                    "continuation_add_done": True,
                    "continuation_add_at": now().isoformat(),
                    "continuation_add_price": price,
                    "continuation_add_notional": add_notional,
                },
                strategy,
            )
            continuation_candidate = Candidate(
                symbol=symbol,
                exchange=candidate.exchange,
                signal=candidate.signal,
                score=candidate.score,
                last=price,
                metrics=continuation_metrics,
            )
            bought = store.buy(
                continuation_candidate,
                cash,
                f"{strategy.name}: continuation add after partial profit",
                add_notional,
            )
            if bought and remaining_entry_notional is not None:
                remaining_entry_notional = max(Decimal("0"), remaining_entry_notional - add_notional)

    positions = store.open_positions()
    if (
        strategy.market == "KR"
        and korea_directional_pair_mode(strategy)
        and market_context.get("session_phase") == "morning-confirmed"
        and not daily_halt
        and not entry_pause_active
        and not broker_entry_limit_reached
    ):
        # The opening order is intentionally a 35% probe. Add toward the
        # confirmed morning allocation only after local index direction,
        # foreign flow and completed momentum bars all agree.
        account = store.account()
        equity = paper_equity(account, positions, latest_prices)
        candidate_by_symbol = {candidate.symbol: candidate for candidate in candidates}
        for position in positions:
            symbol = position["symbol"]
            snapshot = position.get("strategy_snapshot") or {}
            candidate = candidate_by_symbol.get(symbol)
            price = managed_prices.get(symbol)
            if (
                candidate is None
                or price is None
                or symbol in active_entry_symbols
                or symbol in daily_symbol_entry_limit_symbols
                or store.has_active_exit_request(symbol, strategy.market)
                or snapshot.get("directional_scale_in_done")
                or not korea_high_conviction_directional_candidate(candidate, market_context)
            ):
                continue
            target = (
                target_notional_for_symbol(symbol, equity, strategy)
                * position_size_multiplier_for_candidate(strategy, candidate, market_context)
            )
            current_value = Decimal(str(position["qty"])) * price
            cash = Decimal(str(account["cash"]))
            add_notional = cap_automatic_order_notional(
                max(Decimal("0"), target - current_value),
                "KR",
                cash,
            )
            add_notional = cap_korea_directional_notional(
                add_notional,
                strategy,
                store.latest_broker_cash(strategy.market, current_time),
            )
            if remaining_entry_notional is not None:
                add_notional = min(add_notional, remaining_entry_notional)
            if add_notional < MIN_TRADE_NOTIONAL:
                continue
            scale_metrics = strategy_metrics(
                {
                    **snapshot,
                    **candidate.metrics,
                    "directional_scale_in_done": True,
                    "directional_scale_in_at": now().isoformat(),
                    "directional_scale_in_notional": add_notional,
                    "session_phase": market_context.get("session_phase"),
                },
                strategy,
            )
            scale_candidate = Candidate(
                symbol=symbol,
                exchange=candidate.exchange,
                signal=candidate.signal,
                score=candidate.score,
                last=price,
                metrics=scale_metrics,
            )
            if store.buy(
                scale_candidate,
                cash,
                f"{strategy.name}: confirmed morning scale-in",
                add_notional,
            ):
                if remaining_entry_notional is not None:
                    remaining_entry_notional = max(Decimal("0"), remaining_entry_notional - add_notional)
                account = store.account()

    positions = store.open_positions()
    for position in positions:
        if strategy.market == "US" and store.has_active_exit_request(position["symbol"], strategy.market):
            continue
        if (position.get("strategy_snapshot") or {}).get("manual_concentrated_position"):
            continue
        if position["symbol"] in target_symbols:
            continue
        if not can_rebalance(position, strategy):
            continue
        price = managed_prices.get(position["symbol"])
        if price is None:
            continue
        qty = Decimal(str(position["qty"]))
        candidate_metrics = strategy_metrics(next((candidate.metrics for candidate in candidates if candidate.symbol == position["symbol"]), {}), strategy)
        if strategy.rebalance_only_when_faded and position_is_rising(candidate_metrics):
            continue
        store.sell(position, price, qty, f"{strategy.name}: rebalance out", candidate_metrics)
        record_exit_cooldown(strategy, position["symbol"], now())
        exited_symbols.add(position["symbol"])

    positions = store.open_positions()
    account = store.account()
    equity = paper_equity(account, positions, latest_prices)

    for position in positions:
        if strategy.market == "US" and store.has_active_exit_request(position["symbol"], strategy.market):
            continue
        if (position.get("strategy_snapshot") or {}).get("manual_concentrated_position"):
            continue
        if not can_rebalance(position, strategy):
            continue
        price = managed_prices.get(position["symbol"])
        if price is None:
            continue
        qty = Decimal(str(position["qty"]))
        value = qty * price
        target_notional = target_notional_for_symbol(position["symbol"], equity, strategy)
        if value > target_notional * Decimal("1.20"):
            quantity_step = paper_quantity_step(position["symbol"])
            excess_qty = ((value - target_notional) / price).quantize(quantity_step, rounding=ROUND_DOWN)
            candidate_metrics = strategy_metrics(next((candidate.metrics for candidate in candidates if candidate.symbol == position["symbol"]), {}), strategy)
            store.sell(position, price, excess_qty, "rebalance to target allocation", candidate_metrics)

    positions = store.open_positions()
    held_symbols = {position["symbol"] for position in positions}
    for candidate in target_candidates:
        if len(positions) >= effective_max_positions:
            break
        opening_entry = candidate.symbol in opening_entry_symbols
        accelerated_inverse_entry = candidate.symbol in accelerated_inverse_symbols
        defensive_inverse_entry = candidate.symbol in defensive_inverse_symbols
        directional_pair_entry = candidate.symbol in directional_pair_symbols
        if (
            candidate.symbol in held_symbols
            or candidate.symbol in exited_symbols
            or (
                not is_entry_candidate(candidate, strategy)
                and not opening_entry
                and not accelerated_inverse_entry
                and not defensive_inverse_entry
                and not directional_pair_entry
            )
            or dart_blocks_entry(strategy.market, candidate.symbol, market_context)
            or entry_blocked_by_stop_guard(strategy, candidate.symbol, now(), candidate.metrics)
        ):
            continue
        account = store.account()
        cash = Decimal(str(account["cash"]))
        if cash < MIN_TRADE_NOTIONAL:
            break
        dart_signal = dart_signal_for_symbol(candidate.symbol, market_context) if strategy.market == "KR" else {}
        target_notional = (
            target_notional_for_symbol(candidate.symbol, equity, strategy)
            * position_size_multiplier_for_candidate(strategy, candidate, market_context)
            * dart_position_size_multiplier(dart_signal)
            * opening_position_multiplier(strategy, opening_entry)
        )
        target_notional = cap_automatic_order_notional(target_notional, strategy.market, cash)
        target_notional = cap_korea_directional_notional(
            target_notional,
            strategy,
            store.latest_broker_cash(strategy.market, current_time),
        )
        if remaining_entry_notional is not None:
            target_notional = min(target_notional, remaining_entry_notional)
        if target_notional < MIN_TRADE_NOTIONAL:
            break
        instrument_name = latest_names.get(candidate.symbol, "")
        market_metrics = {
            **candidate.metrics,
            "market_direction": market_context.get("direction"),
            "market_risk_level": market_context.get("risk_level"),
            "market_position_size_multiplier": market_context.get("position_size_multiplier"),
            "market_context_summary": market_context.get("summary"),
            "market_us_direction": market_context.get("us_direction"),
            "market_news_sentiment_score": market_context.get("news_sentiment_score"),
            "market_event_risk": market_context.get("event_risk"),
            "dart_risk": dart_signal.get("risk"),
            "dart_sentiment": dart_signal.get("sentiment"),
            "dart_filing_title": dart_signal.get("title"),
            "dart_filing_url": dart_signal.get("url"),
            "opening_mode": opening_entry,
            "aggressive_inverse_entry": accelerated_inverse_entry,
            "defensive_inverse_entry": defensive_inverse_entry,
            "directional_pair_entry": directional_pair_entry,
            "directional_pair_side": market_context.get("directional_pair_side"),
            "planned_target_notional": target_notional,
            "partial_profit_taken": False,
            "continuation_add_done": False,
            "instrument_name": instrument_name,
            "instrument_type": paper_instrument_type(
                candidate.symbol,
                {"instrument_name": instrument_name},
            ),
        }
        enriched_candidate = Candidate(
            symbol=candidate.symbol,
            exchange=candidate.exchange,
            signal=candidate.signal,
            score=candidate.score,
            last=entry_prices.get(candidate.symbol, candidate.last),
            metrics=strategy_metrics(market_metrics, strategy),
        )
        reason = (
            f"{strategy.name}: KR {market_context.get('directional_pair_side')} one-side confirmation"
            if directional_pair_entry
            else (
                f"{strategy.name}: US/news {market_context.get('direction')} opening confirmation"
                if opening_entry
                else (
                    f"{strategy.name}: KR bearish index-inverse rebound confirmation"
                    if defensive_inverse_entry
                    else f"{strategy.name}: {entry_reason(candidate, strategy)}"
                )
            )
        )
        bought = store.buy(enriched_candidate, cash, reason, target_notional)
        if bought and remaining_entry_notional is not None:
            remaining_entry_notional = max(Decimal("0"), remaining_entry_notional - target_notional)
        positions = store.open_positions()
        held_symbols.add(candidate.symbol)

    status = store.snapshot(latest_prices, top, persist=paper_snapshot_allowed(current_time, strategy))
    status["market_context"] = market_context
    return status


def decimal_or_none(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        return Decimal(str(value).replace(",", "").replace("%", "").strip())
    except (ArithmeticError, ValueError):
        return None


def fetch_korea_index_context() -> dict[str, Any]:
    """Read a small, cached KOSPI/KOSDAQ snapshot for the KR risk gate.

    This is deliberately independent of the tick database: an index read must
    not block the real-time collector or the strategy loop when the quote API
    is unavailable.  The existing candidate-based regime remains the fallback.
    """
    global _KR_INDEX_CONTEXT_CACHE
    now_monotonic = time.monotonic()
    if _KR_INDEX_CONTEXT_CACHE and now_monotonic - _KR_INDEX_CONTEXT_CACHE[0] < KR_INDEX_CONTEXT_CACHE_SECONDS:
        return dict(_KR_INDEX_CONTEXT_CACHE[1])

    context: dict[str, Any] = {
        "source": "naver-realtime-index",
        "fetched_at": now().isoformat(),
    }
    headers = {"User-Agent": "lidy-trade/1.0"}
    for index in ("KOSPI", "KOSDAQ"):
        try:
            response = requests.get(
                f"https://polling.finance.naver.com/api/realtime/domestic/index/{index}",
                headers=headers,
                timeout=2.0,
            )
            response.raise_for_status()
            rows = response.json().get("datas") or []
            row = rows[0] if rows else {}
            prefix = index.lower()
            for source_key, target_key in (
                ("closePriceRaw", "close"),
                ("compareToPreviousClosePriceRaw", "change"),
                ("fluctuationsRatioRaw", "change_pct"),
                ("openPriceRaw", "open"),
                ("highPriceRaw", "high"),
                ("lowPriceRaw", "low"),
                ("accumulatedTradingValueRaw", "trading_value"),
            ):
                value = decimal_or_none(row.get(source_key))
                if value is not None:
                    context[f"{prefix}_{target_key}"] = float(value)
            context[f"{prefix}_status"] = str(row.get("marketStatus") or "")
            context["local_traded_at"] = row.get("localTradedAt") or context.get("local_traded_at")
        except (OSError, ValueError, TypeError, requests.RequestException) as exc:
            context[f"{index.lower()}_error"] = str(exc)

    for index in ("KOSPI", "KOSDAQ"):
        try:
            response = requests.get(
                f"https://m.stock.naver.com/api/index/{index}/trend",
                headers=headers,
                timeout=2.0,
            )
            response.raise_for_status()
            trend = response.json()
            prefix = index.lower()
            for source_key, target_key in (
                ("personalValue", "personal_flow"),
                ("foreignValue", "foreign_flow"),
                ("institutionalValue", "institutional_flow"),
            ):
                value = decimal_or_none(trend.get(source_key))
                if value is not None:
                    context[f"{prefix}_{target_key}"] = float(value)
        except (OSError, ValueError, TypeError, requests.RequestException) as exc:
            context[f"{index.lower()}_trend_error"] = str(exc)

    _KR_INDEX_CONTEXT_CACHE = (now_monotonic, context)
    return dict(context)


def korea_index_context_summary(context: dict[str, Any]) -> str:
    kospi = context.get("kospi_change_pct")
    kosdaq = context.get("kosdaq_change_pct")
    if kospi is None and kosdaq is None:
        return "지수 데이터 대기"
    kospi_text = f"코스피 {float(kospi):+.2f}%" if kospi is not None else "코스피 대기"
    kosdaq_text = f"코스닥 {float(kosdaq):+.2f}%" if kosdaq is not None else "코스닥 대기"
    if kosdaq is not None and float(kosdaq) <= -1.0:
        return f"{kospi_text} · {kosdaq_text} · 코스닥 약세 보수진입"
    return f"{kospi_text} · {kosdaq_text}"


def effective_market_context(
    candidates: list[Candidate],
    market: str,
    reference: datetime,
    korea_index_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if market.upper() != "US":
        index_context = korea_index_context or {}
        regime = korea_market_regime(candidates, index_context)
        local_direction = "bearish" if regime == "bearish" else "bullish" if regime == "bullish" else "neutral"
        intelligence = read_market_intelligence()
        external = intelligence.get("korea_strategy") or intelligence.get("strategy") or {}
        external_direction = str(external.get("direction") or "neutral")
        opening_mode = korea_opening_window(reference)
        opening_override = korea_opening_direction_override(reference)
        opening_direction = opening_override or external_direction
        direction = (
            opening_direction
            if opening_mode and opening_direction in {"bullish", "bearish"}
            else local_direction
        )
        risk_rank = {"normal": 0, "elevated": 1, "high": 2}
        kosdaq_change = decimal_or_none(index_context.get("kosdaq_change_pct"))
        kosdaq_weak = kosdaq_change is not None and kosdaq_change <= Decimal("-1.0")
        local_risk = "elevated" if local_direction == "bearish" or kosdaq_weak else "normal"
        external_risk = str(external.get("risk_level") or "normal")
        risk_level = max((local_risk, external_risk), key=lambda value: risk_rank.get(value, 0))
        multiplier = min(1.0, float(external.get("position_size_multiplier") or 1))
        session_phase = korea_session_phase(reference)
        session_multiplier = korea_session_position_multiplier(reference)
        index_summary = korea_index_context_summary(index_context)
        opening_summary = (
            f"개장 모드 · {'당일 계획' if opening_override else '전일 미국장/뉴스'} {opening_direction}"
            if opening_mode
            else f"국내 시장 국면 {regime}"
        )
        return {
            "updated_at": reference.isoformat(),
            "direction": direction,
            "risk_level": risk_level,
            "position_size_multiplier": multiplier,
            "session_phase": session_phase,
            "session_position_size_multiplier": float(session_multiplier),
            "opening_mode": opening_mode,
            "opening_direction_override": opening_override,
            "local_regime": regime,
            "local_direction": local_direction,
            "korea_index": index_context,
            "kosdaq_weak": kosdaq_weak,
            "us_direction": external_direction,
            "news_sentiment_score": int(external.get("sentiment_score") or 0),
            "event_risk": external.get("event_risk"),
            "dart_filing_count": int(external.get("dart_filing_count") or 0),
            "dart_high_risk_count": int(external.get("dart_high_risk_count") or 0),
            "dart_blocked_codes": list(external.get("dart_blocked_codes") or []),
            "dart_caution_codes": list(external.get("dart_caution_codes") or []),
            "dart_positive_codes": list(external.get("dart_positive_codes") or []),
            "dart_signal_by_code": dict(external.get("dart_signal_by_code") or {}),
            "summary": f"{opening_summary} · {index_summary} · {external.get('summary') or '뉴스 중립'}",
        }

    local = market_context_from_candidates(candidates, reference)
    external = read_market_intelligence().get("strategy") or {}
    direction = str(local.get("direction") or "neutral")
    external_direction = str(external.get("direction") or "neutral")
    if direction == "neutral" and external_direction in {"bullish", "bearish"}:
        direction = external_direction
    risk_rank = {"normal": 0, "elevated": 1, "high": 2}
    local_risk = str(local.get("risk_level") or "normal")
    external_risk = str(external.get("risk_level") or "normal")
    risk_level = max((local_risk, external_risk), key=lambda value: risk_rank.get(value, 0))
    multiplier = min(
        float(local.get("position_size_multiplier") or 1),
        float(external.get("position_size_multiplier") or 1),
    )
    return {
        **local,
        "raw_premarket": local,
        "direction": direction,
        "risk_level": risk_level,
        "position_size_multiplier": multiplier,
        "news_sentiment_score": int(external.get("sentiment_score") or 0),
        "event_risk": external.get("event_risk"),
        "summary": f"{local.get('summary')} · {external.get('summary') or '뉴스 중립'}",
    }


def dart_stock_code(symbol: str) -> str:
    """Return the six-digit OpenDART stock code for a Korean market symbol."""
    base = str(symbol or "").strip().upper().split(".", 1)[0]
    return base if re.fullmatch(r"\d{6}", base) else ""


def dart_signal_for_symbol(symbol: str, market_context: dict[str, Any]) -> dict[str, Any]:
    code = dart_stock_code(symbol)
    if not code:
        return {}
    signals = market_context.get("dart_signal_by_code") or {}
    signal = signals.get(code) if isinstance(signals, dict) else None
    return dict(signal) if isinstance(signal, dict) else {}


def dart_blocks_entry(market: str, symbol: str, market_context: dict[str, Any]) -> bool:
    if market.upper() != "KR":
        return False
    code = dart_stock_code(symbol)
    blocked = {str(item) for item in market_context.get("dart_blocked_codes") or []}
    signal = dart_signal_for_symbol(symbol, market_context)
    return bool(code and (code in blocked or signal.get("risk") == "high"))


def dart_position_size_multiplier(signal: dict[str, Any]) -> Decimal:
    """Reduce, but do not increase, exposure for caution-level Korean filings."""
    return Decimal("0.70") if signal.get("risk") == "elevated" else Decimal("1")


def paper_trading_allowed(reference: datetime | None = None, strategy: StrategyConfig | None = None) -> bool:
    current = reference or now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=KST)
    if strategy and strategy.market == "KR":
        kst_now = current.astimezone(KST)
        if kst_now.weekday() >= 5:
            return False
        minutes = kst_now.hour * 60 + kst_now.minute
        profile = profile_for("KR")
        return profile.opening_hour * 60 + profile.opening_minute <= minutes < 15 * 60 + 20
    et_now = current.astimezone(ET)
    if et_now.weekday() >= 5:
        return False
    minutes = et_now.hour * 60 + et_now.minute
    start_minutes = TRADING_START_ET[0] * 60 + TRADING_START_ET[1]
    end_minutes = FORCED_LIQUIDATION_ET[0] * 60 + FORCED_LIQUIDATION_ET[1]
    return start_minutes <= minutes < end_minutes


def paper_liquidation_required(reference: datetime | None = None, strategy: StrategyConfig | None = None) -> bool:
    current = reference or now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=KST)
    if strategy and strategy.market == "KR":
        kst_now = current.astimezone(KST)
        if kst_now.weekday() >= 5:
            return False
        minutes = kst_now.hour * 60 + kst_now.minute
        # Keep retrying after the closing auction until every position is cash.
        return minutes >= 15 * 60 + 20
    et_now = current.astimezone(ET)
    if et_now.weekday() >= 5:
        return False
    minutes = et_now.hour * 60 + et_now.minute
    liquidation_minutes = FORCED_LIQUIDATION_ET[0] * 60 + FORCED_LIQUIDATION_ET[1]
    close_minutes = REGULAR_CLOSE_ET[0] * 60 + REGULAR_CLOSE_ET[1]
    return liquidation_minutes <= minutes < close_minutes


def us_overnight_hold_enabled(symbol: str, strategy: StrategyConfig | None = None) -> bool:
    """Return whether a US position may remain open past the regular close.

    Overnight holding is opt-in by symbol so the normal end-of-session
    liquidation remains the default for every other position.  The setting is
    intentionally independent of the entry source: both automatic and manual
    TSLA positions use the same risk rule, while hard stops are still checked
    in the close-time liquidation branch.
    """
    if strategy is not None and strategy.market != "US":
        return False
    value = os.getenv("PAPER_US_OVERNIGHT_SYMBOLS", "TSLA")
    configured = {
        item.strip().upper().replace("/", ".")
        for item in value.split(",")
        if item.strip()
    }
    normalized = str(symbol or "").strip().upper().replace("/", ".")
    return bool(normalized and normalized in configured)


def paper_snapshot_allowed(reference: datetime | None = None, strategy: StrategyConfig | None = None) -> bool:
    """Return whether a graph snapshot belongs to an executable market session."""
    current = reference or now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=KST)
    if strategy and strategy.market == "KR":
        kst_now = current.astimezone(KST)
        if kst_now.weekday() >= 5:
            return False
        profile = profile_for("KR")
        minutes = kst_now.hour * 60 + kst_now.minute
        start_minutes = profile.opening_hour * 60 + profile.opening_minute
        return start_minutes <= minutes < 15 * 60 + 30
    et_now = current.astimezone(ET)
    if et_now.weekday() >= 5:
        return False
    minutes = et_now.hour * 60 + et_now.minute
    start_minutes = TRADING_START_ET[0] * 60 + TRADING_START_ET[1]
    close_minutes = REGULAR_CLOSE_ET[0] * 60 + REGULAR_CLOSE_ET[1]
    return start_minutes <= minutes < close_minutes


def strategy_metrics(metrics: dict[str, Any], strategy: StrategyConfig) -> dict[str, Any]:
    payload = {
        **metrics,
        "strategy": strategy.name,
        "account_id": strategy.account_id,
        "market": strategy.market,
        "currency": strategy.currency,
    }
    if stop_guard_enabled(strategy):
        payload["entry_guard"] = {
            "cooldown_minutes": reentry_cooldown_minutes(strategy),
            "stop_reentry_cooldown_minutes": stop_reentry_cooldown_minutes(strategy),
            "rebound_confirmation_cycles": (
                int(decimal_env("PAPER_KR_REBOUND_CONFIRMATION_CYCLES", "2"))
                if strategy.market == "KR" else None
            ),
            "dayban_stop_count": DAYBAN_STOP_COUNT,
            "dayban_window_minutes": DAYBAN_STOP_WINDOW_MINUTES,
            "entry_signals": "HOT/UP" if paper_data_collection_mode(strategy) or performance_up_entries_enabled(strategy) else "HOT",
            "high_risk_fraction": float(HIGH_RISK_TARGET_FRACTION),
            "high_risk_symbols": sorted(HIGH_RISK_CUSTOM_SYMBOLS),
            "daily_loss_limit_pct": float(strategy.daily_loss_limit_pct or 0),
            "data_collection_mode": paper_data_collection_mode(strategy),
            "us_strategy_stop_pause": "2 stops / 30m -> 30m" if strategy.market == "US" else None,
            "us_sector_stop_pause": "2 stops / 30m -> 60m" if strategy.market == "US" else None,
            "session_vwap_filter": strategy.market == "US",
        }
    if kr_financing_enabled(strategy):
        payload["financing_preference"] = "credit-or-margin"
        payload["gross_exposure_cap"] = float(kr_gross_exposure())
        payload["intraday_financing_only"] = True
    return payload

def stop_guard_enabled(strategy: StrategyConfig | None = None) -> bool:
    return strategy is not None


def env_enabled(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def configured_collection_account_ids() -> set[str]:
    if not env_enabled("PAPER_DATA_COLLECTION_MODE"):
        return set()
    return {
        value.strip()
        for value in os.getenv("PAPER_DATA_COLLECTION_ACCOUNTS", "").split(",")
        if value.strip()
    }


def paper_data_collection_mode(strategy: StrategyConfig | None = None) -> bool:
    if not env_enabled("PAPER_DATA_COLLECTION_MODE"):
        return False
    configured = configured_collection_account_ids()
    if strategy is None or not configured:
        return True
    return strategy.account_id in configured or strategy.name in configured


def performance_up_entries_enabled(strategy: StrategyConfig | None = None) -> bool:
    if strategy is not None and strategy.market == "KR" and os.getenv("PAPER_KR_PERFORMANCE_ALLOW_UP") is not None:
        return env_enabled("PAPER_KR_PERFORMANCE_ALLOW_UP")
    return env_enabled("PAPER_PERFORMANCE_ALLOW_UP")


def bigtech_watch_entry_enabled(candidate: Candidate, strategy: StrategyConfig) -> bool:
    """Allow only confirmed, high-score watch signals for configured US leaders."""
    if strategy.market != "US" or not env_enabled("PAPER_US_ALLOW_BIGTECH_WATCH_ENTRIES"):
        return False
    configured = {
        value.strip().upper()
        for value in os.getenv(
            "PAPER_US_BIGTECH_WATCH_SYMBOLS",
            "NVDA,MSFT,AMZN,GOOGL,META,AVGO,ORCL,AMD",
        ).split(",")
        if value.strip()
    }
    if candidate.symbol.upper() not in configured or not candidate.metrics.get("confirmed_5m"):
        return False
    return candidate.score >= decimal_env("PAPER_US_BIGTECH_WATCH_MIN_SCORE", "3.5")


def selection_quality_allowed(
    candidate: Candidate,
    strategy: StrategyConfig,
    rebound: bool = False,
) -> bool:
    """Apply the live, performance-mode candidate quality policy.

    Collection accounts intentionally bypass this policy so their samples are
    still useful.  Performance accounts require a closed five-minute bar and
    stronger trend/score evidence.  Korean KOSDAQ and leveraged long names
    are excluded from automatic entries by default; a defensive inverse is
    admitted through its separate regime-confirmed path.
    """
    if paper_data_collection_mode(strategy):
        return True
    market = strategy.market.upper()
    if market == "KR":
        if not automatic_instrument_entry_allowed(candidate, strategy):
            return False
        if not env_enabled("PAPER_KR_SELECTION_QUALITY_ENABLED"):
            return True
        symbol = candidate.symbol.upper()
        if (
            env_enabled("PAPER_KR_BLOCK_KOSDAQ_ENTRIES")
            and symbol.endswith(".KQ")
        ):
            return False
        if not bool(candidate.metrics.get("confirmed_5m")):
            return False
        if candidate.score < decimal_env("PAPER_KR_MIN_ENTRY_SCORE", "12"):
            return False
        trend = Decimal(str(candidate.metrics.get("trend_60m") or 0))
        momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
        momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
        if rebound:
            min_trend = signed_decimal_env("PAPER_KR_SELECTION_REBOUND_MIN_TREND_60M", "-5.0")
        else:
            min_trend = max(
                strategy.min_trend_60m,
                decimal_env("PAPER_KR_SELECTION_MIN_TREND_60M", "0.25"),
            )
        min_momentum_15m = max(
            strategy.min_momentum_15m,
            decimal_env("PAPER_KR_SELECTION_MIN_MOMENTUM_15M", "0.10"),
        )
        min_momentum_5m = max(
            strategy.min_momentum_5m or Decimal("0"),
            decimal_env("PAPER_KR_SELECTION_MIN_MOMENTUM_5M", "0.05"),
        )
        quality_allowed = bool(
            trend >= min_trend
            and momentum_15m >= min_momentum_15m
            and momentum_5m >= min_momentum_5m
        )
        return quality_allowed and korea_expected_edge_allowed(candidate, strategy)
    if market == "US":
        if not env_enabled("PAPER_US_SELECTION_QUALITY_ENABLED"):
            return True
        provisional_us = us_provisional_entry_allowed(candidate, strategy)
        if not bool(candidate.metrics.get("confirmed_5m")) and not provisional_us:
            return False
        if candidate.score < decimal_env("PAPER_US_SELECTION_MIN_SCORE", "18"):
            return False
        if (
            strategy.name == "scalp-fast"
            and candidate.score < decimal_env("PAPER_US_SCALP_MIN_SCORE", "20")
        ):
            return False
        if (
            strategy.name == "scalp-fast"
            and Decimal(str(candidate.metrics.get("volume_spike") or 0))
            < decimal_env("PAPER_US_SCALP_MIN_VOLUME_SPIKE", "1.0")
        ):
            return False
        watch_only = {
            item.split(":", 1)[0].strip().upper()
            for item in US_WATCH_ONLY_SYMBOLS
        }
        if env_enabled("PAPER_US_BLOCK_WATCH_ONLY_ENTRIES") and candidate.symbol.upper() in watch_only:
            return False
    return True


def us_provisional_entry_allowed(candidate: Candidate, strategy: StrategyConfig) -> bool:
    """Allow a tightly bounded early US entry after the regular-session feed is ready.

    A closed five-minute bar remains the normal requirement. This exception is
    limited to high-score HOT/REBOUND signals with positive momentum and VWAP
    alignment, avoiding idle cycles while the current five-minute bucket is
    still open.
    """
    if (
        strategy.market != "US"
        or not env_enabled("PAPER_US_PROVISIONAL_ENTRY_ENABLED")
        or candidate.metrics.get("confirmed_5m")
        or not candidate.metrics.get("regular_session_5m_ready")
        or candidate.signal not in {"HOT", "REBOUND"}
        or candidate.score < decimal_env("PAPER_US_PROVISIONAL_MIN_SCORE", "24")
        or candidate.metrics.get("above_session_vwap") is False
    ):
        return False
    trend = Decimal(str(candidate.metrics.get("trend_60m") or 0))
    momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    volume_spike = Decimal(str(candidate.metrics.get("volume_spike") or 0))
    return bool(
        trend >= strategy.min_trend_60m
        and momentum_15m >= strategy.min_momentum_15m
        and momentum_5m >= decimal_env("PAPER_US_PROVISIONAL_MIN_MOMENTUM_5M", "0.15")
        and volume_spike >= decimal_env("PAPER_US_PROVISIONAL_MIN_VOLUME_SPIKE", "0.75")
    )


def decimal_env(name: str, default: str = "0") -> Decimal:
    try:
        return max(Decimal("0"), Decimal(os.getenv(name, default).strip()))
    except (ValueError, ArithmeticError):
        return Decimal(default)


def signed_decimal_env(name: str, default: str = "0") -> Decimal:
    """Read a decimal threshold without clamping intentional negative values."""
    try:
        return Decimal(os.getenv(name, default).strip())
    except (ValueError, ArithmeticError):
        return Decimal(default)


def kr_financing_enabled(strategy: StrategyConfig | None = None) -> bool:
    return bool(
        strategy is not None
        and strategy.market == "KR"
        and env_enabled("PAPER_KR_MARGIN_ENABLED")
    )


def kr_gross_exposure() -> Decimal:
    # Two times equity keeps one 0.8% breakout stop near the existing 2%
    # strategy daily-loss boundary while still exercising intraday margin.
    return min(Decimal("2"), max(Decimal("1"), decimal_env("PAPER_KR_GROSS_EXPOSURE", "2")))


def selected_kr_strategies() -> tuple[StrategyConfig, ...]:
    """Return Korean strategy sleeves sharing the broker gross-exposure cap."""
    configured = os.getenv("PAPER_KR_ACTIVE_STRATEGIES", "").strip()
    if configured:
        selected_names = list(dict.fromkeys(name.strip() for name in configured.split(",") if name.strip()))
    else:
        legacy = os.getenv("PAPER_KR_ACTIVE_STRATEGY", "volume-breakout").strip() or "volume-breakout"
        selected_names = [legacy]
    by_name = {strategy.name: strategy for strategy in (*KR_STRATEGIES, KR_DIRECTIONAL_STRATEGY)}
    unknown = [name for name in selected_names if name not in by_name]
    if unknown:
        choices = ", ".join(by_name)
        raise ValueError(f"unknown Korean strategies={','.join(unknown)}; choose from {choices}")
    selected = tuple(by_name[name] for name in selected_names)
    if selected and kr_financing_enabled(selected[0]):
        selected = tuple(replace(strategy, target_fraction=kr_gross_exposure(), max_positions=1) for strategy in selected)
    return selected


def strategy_starting_cash_allocations(
    strategies: tuple[StrategyConfig, ...],
    starting_cash: Decimal,
    market: str,
) -> dict[str, Decimal]:
    if not strategies:
        return {}
    if market.upper() != "KR":
        return {strategy.account_id: starting_cash for strategy in strategies}
    sleeve_cash = starting_cash / Decimal(len(strategies))
    return {strategy.account_id: sleeve_cash for strategy in strategies}


def paper_market_for_symbol(symbol: str) -> str:
    return "KR" if symbol.upper().endswith((".KS", ".KQ")) else "US"


def paper_commission_rate(symbol: str) -> Decimal:
    return decimal_env(f"PAPER_{paper_market_for_symbol(symbol)}_COMMISSION_RATE")


def paper_slippage_rate(symbol: str) -> Decimal:
    return decimal_env(f"PAPER_{paper_market_for_symbol(symbol)}_SLIPPAGE_RATE")


def paper_instrument_type(symbol: str, metadata: dict[str, Any] | None = None) -> str:
    if paper_market_for_symbol(symbol) != "KR":
        return "equity"
    details = metadata or {}
    explicit_type = str(details.get("instrument_type") or "").strip().lower()
    if explicit_type in {"fund", "etf", "etn"}:
        return "fund"
    name = str(details.get("instrument_name") or details.get("name") or "").strip().upper()
    if "ETF" in name or "ETN" in name or name.startswith(KOREA_FUND_NAME_PREFIXES):
        return "fund"
    return "equity"


def paper_sell_tax_rate(symbol: str, metadata: dict[str, Any] | None = None) -> Decimal:
    if paper_instrument_type(symbol, metadata) == "fund":
        return decimal_env("PAPER_KR_FUND_SELL_TAX_RATE")
    return decimal_env(f"PAPER_{paper_market_for_symbol(symbol)}_SELL_TAX_RATE")


def effective_take_profit_pct(
    position: dict[str, Any],
    strategy: StrategyConfig,
) -> Decimal | None:
    """Raise domestic profit targets above fees, tax, and the net-profit floor."""
    if strategy.take_profit_pct is None:
        return None
    if strategy.market != "KR":
        return strategy.take_profit_pct
    symbol = str(position.get("symbol") or "")
    metadata = position.get("strategy_snapshot") or {}
    sell_factor = (Decimal("1") - paper_slippage_rate(symbol)) * (
        Decimal("1") - paper_commission_rate(symbol) - paper_sell_tax_rate(symbol, metadata)
    )
    if sell_factor <= 0:
        return strategy.take_profit_pct
    min_net = decimal_env("PAPER_KR_MIN_NET_PROFIT_PCT", "0.002")
    cost_aware = ((Decimal("1") + min_net) / sell_factor) - Decimal("1")
    configured_floor = decimal_env("PAPER_KR_MIN_GROSS_TAKE_PROFIT_PCT", "0.012")
    return max(strategy.take_profit_pct, cost_aware, configured_floor)


def protect_net_lock_pct(strategy: StrategyConfig) -> Decimal:
    return max(strategy.protect_lock_pct, decimal_env("PAPER_PROTECT_NET_BUFFER_PCT", "0.001"))


def protected_stop_quote(position: dict[str, Any], strategy: StrategyConfig) -> Decimal:
    symbol = str(position["symbol"])
    entry = Decimal(str(position["avg_entry"]))
    metadata = position.get("strategy_snapshot") or {}
    sell_factor = (
        Decimal("1")
        - paper_slippage_rate(symbol)
        - protect_execution_buffer_pct(strategy)
    ) * (
        Decimal("1") - paper_commission_rate(symbol) - paper_sell_tax_rate(symbol, metadata)
    )
    if sell_factor <= 0:
        return entry
    return entry * (Decimal("1") + protect_net_lock_pct(strategy)) / sell_factor


def protect_min_hold_minutes(strategy: StrategyConfig) -> int:
    """Delay profit protection long enough to avoid quote-noise exits."""
    market = strategy.market.upper()
    default = 3 if market == "KR" else 5 if market == "US" else 0
    try:
        configured = int(os.getenv(f"PAPER_{market}_PROTECT_MIN_HOLD_MINUTES", str(default)))
    except ValueError:
        configured = default
    return max(0, configured)


def protect_execution_buffer_pct(strategy: StrategyConfig) -> Decimal:
    """Reserve room for broker-price drift beyond modeled quote slippage."""
    default = "0.003" if strategy.market.upper() == "US" else "0"
    return min(
        Decimal("0.02"),
        decimal_env(f"PAPER_{strategy.market.upper()}_PROTECT_EXECUTION_BUFFER_PCT", default),
    )


def estimated_exit_net_return(
    position: dict[str, Any],
    strategy: StrategyConfig,
    quote_price: Decimal,
) -> Decimal:
    """Estimate net return from the confirmed basis and conservative costs."""
    entry = Decimal(str(position.get("avg_entry") or 0))
    if entry <= 0:
        return Decimal("0")
    symbol = str(position.get("symbol") or "")
    metadata = position.get("strategy_snapshot") or {}
    sell_factor = (
        Decimal("1")
        - paper_slippage_rate(symbol)
        - protect_execution_buffer_pct(strategy)
    ) * (
        Decimal("1") - paper_commission_rate(symbol) - paper_sell_tax_rate(symbol, metadata)
    )
    return (quote_price * max(Decimal("0"), sell_factor) / entry) - Decimal("1")


def effective_protect_trigger_pct(
    position: dict[str, Any],
    strategy: StrategyConfig,
) -> Decimal | None:
    """Arm protection only after costs, locked profit, and a giveback buffer.

    The configured strategy trigger used to be lower than Kiwoom mock's
    round-trip domestic costs.  The stop could therefore arm and fire on the
    same small uptick.  Require a real profit excursion above the protected
    stop before allowing it to close the position.
    """
    if strategy.protect_trigger_pct is None:
        return None
    entry = Decimal(str(position.get("avg_entry") or 0))
    if entry <= 0:
        return strategy.protect_trigger_pct
    protected_gain = (protected_stop_quote(position, strategy) / entry) - Decimal("1")
    default_buffer = "0.003" if strategy.market == "KR" else "0.004" if strategy.market == "US" else "0"
    arm_buffer = max(
        Decimal("0"),
        decimal_env(f"PAPER_{strategy.market}_PROTECT_ARM_BUFFER_PCT", default_buffer),
    )
    return max(strategy.protect_trigger_pct, protected_gain + arm_buffer)


def profit_protect_triggered(
    position: dict[str, Any],
    strategy: StrategyConfig,
    price: Decimal,
    high_gain: Decimal,
    *,
    reference: datetime | None = None,
) -> bool:
    trigger = effective_protect_trigger_pct(position, strategy)
    if trigger is None:
        return False
    if holding_minutes(position, reference) < protect_min_hold_minutes(strategy):
        return False
    return high_gain >= trigger and price <= protected_stop_quote(position, strategy)


def partial_take_profit_fraction(symbol: str | None = None) -> Decimal:
    symbol_key = str(symbol or "").strip().upper().replace("/", ".")
    env_name = "PAPER_US_TSLA_PARTIAL_TAKE_PROFIT_FRACTION" if symbol_key == "TSLA" else "PAPER_PARTIAL_TAKE_PROFIT_FRACTION"
    default = "0.10" if symbol_key == "TSLA" else "0.5"
    configured = decimal_env(env_name, default)
    return max(Decimal("0.10"), min(Decimal("0.90"), configured))


def partial_take_profit_quantity(symbol: str, qty: Decimal) -> Decimal:
    step = paper_quantity_step(symbol)
    partial_qty = (qty * partial_take_profit_fraction(symbol)).quantize(step, rounding=ROUND_DOWN)
    # A one-share Korean position cannot be split; realize it in full.
    return qty if partial_qty <= 0 else min(qty, partial_qty)


def paper_quantity_step(symbol: str) -> Decimal:
    if symbol.upper().endswith((".KS", ".KQ")):
        return Decimal("1")
    if env_enabled("PAPER_US_INTEGER_QUANTITY"):
        return Decimal("1")
    return Decimal("0.00000001")


def continuation_add_allowed(
    position: dict[str, Any],
    candidate: Candidate | None,
    price: Decimal,
) -> bool:
    snapshot = position.get("strategy_snapshot") or {}
    if (
        snapshot.get("manual_no_add")
        or not snapshot.get("partial_profit_taken")
        or snapshot.get("continuation_add_done")
    ):
        return False
    if candidate is None or candidate.signal not in {"HOT", "UP"} or candidate.score <= 0:
        return False
    metrics = candidate.metrics
    if not bool(metrics.get("confirmed_5m")) or not position_is_rising(metrics):
        return False
    if metrics.get("above_session_vwap") is False:
        return False
    partial_price = Decimal(str(snapshot.get("partial_profit_price") or 0))
    if partial_price <= 0:
        return False
    trigger = max(Decimal("0"), decimal_env("PAPER_CONTINUATION_ADD_TRIGGER_PCT", "0.004"))
    near_high_pct = max(Decimal("0"), decimal_env("PAPER_CONTINUATION_NEAR_HIGH_PCT", "0.0015"))
    high = max(Decimal(str(position.get("highest_price") or price)), price)
    return price >= partial_price * (Decimal("1") + trigger) and price >= high * (Decimal("1") - near_high_pct)


def paper_execution_price(symbol: str, quote_price: Decimal, side: str) -> Decimal:
    slippage = paper_slippage_rate(symbol)
    multiplier = Decimal("1") + slippage if side.upper() == "BUY" else Decimal("1") - slippage
    return max(Decimal("0"), quote_price * multiplier).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)


def data_collection_minutes(name: str, default: int) -> int:
    try:
        configured = int(os.getenv(name, str(default)).strip())
    except ValueError:
        return default
    return max(1, configured)


def float_env(name: str, default: float, minimum: float = 0.1) -> float:
    try:
        configured = float(os.getenv(name, str(default)).strip())
    except ValueError:
        return default
    return max(minimum, configured)


def parse_iso_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=KST)
    return parsed


def tick_age_seconds(tick: dict[str, Any], reference: datetime | None = None) -> float | None:
    tick_time = parse_iso_datetime(tick.get("time"))
    if tick_time is None:
        return None
    current = reference or now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=KST)
    return (current.astimezone(timezone.utc) - tick_time.astimezone(timezone.utc)).total_seconds()


def tick_is_fresh(
    tick: dict[str, Any],
    max_age_seconds: float,
    reference: datetime | None = None,
) -> bool:
    age = tick_age_seconds(tick, reference)
    return age is not None and -5.0 <= age <= max_age_seconds


def korea_realtime_feed_status(reference: datetime | None = None) -> dict[str, Any]:
    required = env_enabled("PAPER_KR_REQUIRE_LIVE_FEED")
    if not required:
        return {"required": False, "ready": True, "state": "not_required", "detail": "실시간 피드 차단 미사용"}
    status_path = Path(
        os.getenv("KIWOOM_BRIDGE_STATUS_FILE", DEFAULT_KR_BRIDGE_STATUS_FILE)
    ).expanduser()
    if not status_path.is_file():
        return {"required": True, "ready": False, "state": "not_started", "detail": "웹소켓 상태 없음"}
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return {"required": True, "ready": False, "state": "error", "detail": f"웹소켓 상태 오류: {exc}"}
    updated_at = parse_iso_datetime(payload.get("updated_at"))
    current = reference or now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=KST)
    age_seconds = (
        (current.astimezone(timezone.utc) - updated_at.astimezone(timezone.utc)).total_seconds()
        if updated_at is not None
        else None
    )
    max_age = float_env("PAPER_KR_FEED_HEARTBEAT_MAX_AGE_SECONDS", 45.0)
    state = str(payload.get("state") or "unknown")
    fresh = age_seconds is not None and -5.0 <= age_seconds <= max_age
    connected = state in {"connected", "streaming"} and payload.get("kiwoom_connected") is not False
    ready = fresh and connected
    return {
        "required": True,
        "ready": ready,
        "state": state,
        "detail": str(payload.get("detail") or state),
        "age_seconds": round(age_seconds, 1) if age_seconds is not None else None,
        "last_tick_at": payload.get("last_tick_at"),
        "last_heartbeat_at": payload.get("last_heartbeat_at"),
        "subscribed_symbols": int(payload.get("subscribed_symbols") or 0),
        "received_trades": int(payload.get("received_trades") or 0),
        "dropped_count": int(payload.get("dropped_count") or 0),
    }


def rank_candidate_cache_seconds(market: str, opening_bucket: str = "") -> float:
    if opening_bucket:
        return float_env("PAPER_KR_OPENING_RANK_SECONDS", 2.0)
    if market.upper() == "KR":
        return float_env("PAPER_KR_RANK_SECONDS", KR_RANK_CANDIDATE_CACHE_SECONDS)
    return float_env("PAPER_US_RANK_SECONDS", RANK_CANDIDATE_CACHE_SECONDS)


def stop_cluster_pause_until(
    events: list[datetime],
    reference: datetime,
    window_minutes: int = 30,
    pause_minutes: int = 30,
) -> datetime | None:
    """Return the latest pause caused by two stop-losses inside one window."""
    window = timedelta(minutes=window_minutes)
    pause = timedelta(minutes=pause_minutes)
    clustered: deque[datetime] = deque()
    pause_until: datetime | None = None
    for event in sorted(event for event in events if event <= reference):
        while clustered and event - clustered[0] > window:
            clustered.popleft()
        clustered.append(event)
        if len(clustered) >= 2:
            candidate = event + pause
            pause_until = candidate if pause_until is None else max(pause_until, candidate)
            clustered.clear()
    return pause_until if pause_until is not None and pause_until > reference else None


def reentry_cooldown_minutes(strategy: StrategyConfig | None = None) -> int:
    if not paper_data_collection_mode(strategy):
        return REENTRY_COOLDOWN_MINUTES
    return data_collection_minutes("PAPER_DATA_COOLDOWN_MINUTES", DATA_COLLECTION_COOLDOWN_MINUTES)


def stop_reentry_cooldown_minutes(strategy: StrategyConfig | None = None) -> int:
    """Use a longer same-symbol cooldown after a hard stop in Korea."""
    base = reentry_cooldown_minutes(strategy)
    if strategy is None or strategy.market != "KR" or paper_data_collection_mode(strategy):
        return base
    configured = max(
        base,
        int(decimal_env("PAPER_KR_STOP_REENTRY_COOLDOWN_MINUTES", "120")),
    )
    return configured


def stagnant_min_hold_minutes(
    strategy: StrategyConfig | None = None,
    position: dict[str, Any] | None = None,
) -> int:
    snapshot = (position or {}).get("strategy_snapshot") or {}
    manual_override = snapshot.get("manual_stagnant_min_hold_minutes")
    if manual_override not in (None, ""):
        try:
            return max(0, int(manual_override))
        except (TypeError, ValueError):
            pass
    if not paper_data_collection_mode(strategy):
        return STAGNANT_MIN_HOLD_MINUTES
    return data_collection_minutes(
        "PAPER_DATA_STAGNANT_MIN_HOLD_MINUTES",
        DATA_COLLECTION_STAGNANT_MIN_HOLD_MINUTES,
    )


def market_regime_allows_entry(
    strategy: StrategyConfig,
    regime: str,
    candidate: Candidate | None = None,
    market_context: dict[str, Any] | None = None,
) -> bool:
    if strategy.market != "KR" or paper_data_collection_mode(strategy):
        return True
    if (
        candidate is not None
        and market_context
        and market_context.get("kosdaq_weak") is True
        and candidate.symbol.upper().endswith(".KQ")
    ):
        # When KOSDAQ is materially weaker than KOSPI, keep KQ entries only
        # for confirmed high-conviction signals.  KOSPI names and index
        # inverse hedges continue through the normal regime gate.
        return bool(
            candidate.signal in {"HOT", "REBOUND"}
            and candidate.score > 0
            and candidate.metrics.get("confirmed_5m")
            and Decimal(str(candidate.metrics.get("momentum_15m") or 0)) >= 0
    )
    if regime != "mixed":
        return True
    if candidate is None:
        return False
    if (
        candidate.symbol.upper().endswith(".KS")
        and candidate.signal == "UP"
        and env_enabled("PAPER_KR_MIXED_KOSPI_UP_ENABLED")
    ):
        # In a split tape, permit a confirmed KOSPI continuation signal while
        # leaving the weaker KOSDAQ sleeve on the stricter HOT/REBOUND gate.
        return bool(
            candidate.score > 0
            and (candidate.metrics.get("confirmed_5m") or korea_provisional_up_candidate(candidate, strategy))
        )
    if not env_enabled("PAPER_KR_MIXED_HOT_ENABLED"):
        return False
    # Mixed markets may take a completed high-conviction signal while the
    # ordinary entry filters continue to reject low-priced and extended names.
    return bool(
        candidate.signal in {"HOT", "REBOUND"}
        and candidate.score > 0
        and candidate.metrics.get("confirmed_5m")
    )


def market_direction_allows_entry(
    strategy: StrategyConfig,
    candidate: Candidate,
    market_context: dict[str, Any],
) -> bool:
    if strategy.market != "US":
        return True
    direction = str(market_context.get("direction") or "neutral").lower()
    is_inverse = candidate.symbol in INVERSE_SYMBOLS
    if direction == "bullish":
        # A candidate trading below its own session VWAP is not allowed to
        # turn a bullish market call into a weak relative-strength long.
        return not is_inverse and candidate.metrics.get("above_session_vwap") is not False
    if direction == "bearish":
        if not is_inverse:
            return False
        qqq_below_vwap = market_context.get("qqq_above_session_vwap") is False
        if candidate.symbol == "SOXS":
            return bool(
                market_context.get("technology_regime") == "bearish"
                and qqq_below_vwap
                and market_context.get("soxl_above_session_vwap") is False
            )
        if candidate.symbol == "SQQQ":
            return bool(market_context.get("qqq_bearish") and qqq_below_vwap)
        return True
    if direction == "neutral":
        # Keep neutral markets selective, but do not leave the account idle:
        # only confirmed HOT/UP candidates aligned with their session VWAP may
        # open a long position.  Inverse products still require a directional
        # market call, so they remain blocked here.
        return bool(
            env_enabled("PAPER_US_ALLOW_NEUTRAL_ENTRIES")
            and not is_inverse
            and (
                candidate.signal in {"HOT", "UP", "REBOUND"}
                or bigtech_watch_entry_enabled(candidate, strategy)
            )
            and candidate.metrics.get("above_session_vwap") is not False
        )
    return False


def us_aggressive_inverse_momentum_ceiling() -> Decimal:
    return max(Decimal("2"), decimal_env("PAPER_US_AGGRESSIVE_INVERSE_MAX_MOMENTUM_5M", "3.0"))


def kr_entry_momentum_ceiling() -> Decimal:
    return min(
        Decimal("6"),
        max(Decimal("3"), decimal_env("PAPER_KR_MAX_MOMENTUM_5M", "3.0")),
    )


def is_us_aggressive_inverse_candidate(
    candidate: Candidate,
    strategy: StrategyConfig,
    market_context: dict[str, Any],
) -> bool:
    if not env_enabled("PAPER_US_AGGRESSIVE_INVERSE_ENABLED", True):
        return False
    if strategy.market != "US" or candidate.symbol not in {"SQQQ", "SOXS"}:
        return False
    if candidate.signal not in {"HOT", "UP"} or not candidate.metrics.get("regular_session_5m_ready"):
        return False
    if not market_direction_allows_entry(strategy, candidate, market_context):
        return False
    trend = Decimal(str(candidate.metrics.get("trend_60m") or 0))
    momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    return bool(
        candidate.score > 0
        and trend >= strategy.min_trend_60m
        and momentum_15m >= strategy.min_momentum_15m
        and Decimal("0.15") <= momentum_5m <= us_aggressive_inverse_momentum_ceiling()
    )


def position_size_multiplier_for_candidate(
    strategy: StrategyConfig,
    candidate: Candidate,
    market_context: dict[str, Any],
) -> Decimal:
    base = Decimal(str(market_context.get("position_size_multiplier") or 1))
    if strategy.market == "KR":
        # A context-less sizing call is used by diagnostics/tests and should
        # not silently inherit the wall-clock session multiplier.  Production
        # strategy contexts always carry ``updated_at`` from the market
        # snapshot, so session sizing remains active there.
        reference = parse_iso_datetime(market_context.get("updated_at"))
        if reference is not None:
            high_conviction = korea_high_conviction_directional_candidate(candidate, market_context)
            session_limit = korea_session_position_multiplier(reference, high_conviction=high_conviction)
            base = min(base, session_limit)
        if str(market_context.get("risk_level") or "").lower() in {"elevated", "high"}:
            # A bearish/high-risk tape can produce a valid inverse signal and
            # still reverse sharply. Keep the signal, but make the first risk
            # unit smaller so one failed rebound cannot dominate the sleeve.
            base = min(
                base,
                max(
                    Decimal("0.10"),
                    min(
                        Decimal("1"),
                        decimal_env("PAPER_KR_STRESSED_MARKET_POSITION_MULTIPLIER", "0.25"),
                    ),
                ),
            )
    if korea_directional_pair_mode(strategy) and candidate.symbol in KOREA_DIRECTIONAL_SYMBOLS:
        return min(
            Decimal("1"),
            decimal_env("PAPER_KR_DIRECTIONAL_POSITION_MULTIPLIER", "1.0"),
            base,
        )
    if strategy.market == "KR":
        role = str(candidate.metrics.get("universe_role") or korea_universe_role(candidate.symbol)).lower()
        if role == "core":
            core_limit = min(
                Decimal("1"),
                max(Decimal("0.25"), decimal_env("PAPER_KR_CORE_POSITION_MULTIPLIER", "1.0")),
            )
            base = min(base, core_limit)
        elif role == "momentum":
            # Keep the rotating sleeve meaningful while reserving the larger
            # allocations for the stable core universe.
            momentum_limit = min(
                Decimal("1"),
                max(Decimal("0.25"), decimal_env("PAPER_KR_MOMENTUM_POSITION_MULTIPLIER", "0.75")),
            )
            base = min(base, momentum_limit)
        elif role == "hedge":
            hedge_limit = min(
                Decimal("1"),
                max(Decimal("0.10"), decimal_env("PAPER_KR_HEDGE_POSITION_MULTIPLIER", "0.50")),
            )
            base = min(base, hedge_limit)
    if (
        strategy.market == "KR"
        and candidate.symbol.upper().endswith(".KQ")
        and market_context.get("kosdaq_weak") is True
    ):
        weak_limit = min(
            Decimal("1"),
            max(
                Decimal("0.05"),
                decimal_env("PAPER_KR_KOSDAQ_WEAK_POSITION_MULTIPLIER", "0.20"),
            ),
        )
        return min(base, weak_limit)
    if (
        strategy.market == "KR"
        and candidate.symbol in KOREA_INDEX_INVERSE_SYMBOLS
        and str(market_context.get("local_regime") or "") == "bearish"
    ):
        defensive_limit = min(
            Decimal("1"),
            max(
                Decimal("0.10"),
                decimal_env("PAPER_KR_DEFENSIVE_INVERSE_POSITION_MULTIPLIER", "0.40"),
            ),
        )
        return min(base, defensive_limit)
    if (
        strategy.market == "KR"
        and str(market_context.get("local_regime") or "") == "mixed"
        and env_enabled("PAPER_KR_MIXED_HOT_ENABLED")
    ):
        mixed_limit = min(
            Decimal("1"),
            max(Decimal("0.10"), decimal_env("PAPER_KR_MIXED_POSITION_MULTIPLIER", "0.40")),
        )
        return min(base, mixed_limit)
    if (
        strategy.market == "US"
        and candidate.symbol not in INVERSE_SYMBOLS
        and market_context.get("technology_recovery") is True
        and str(market_context.get("risk_level") or "normal") != "high"
        and str(market_context.get("event_risk") or "") != "high"
    ):
        recovery = min(
            Decimal("1"),
            decimal_env("PAPER_US_AGGRESSIVE_RECOVERY_POSITION_MULTIPLIER", "0.90"),
        )
        return max(base, recovery)
    if not is_us_aggressive_inverse_candidate(candidate, strategy, market_context):
        return base
    aggressive = min(
        Decimal("1"),
        decimal_env("PAPER_US_AGGRESSIVE_INVERSE_POSITION_MULTIPLIER", "0.90"),
    )
    return max(base, aggressive)


def opening_position_multiplier(strategy: StrategyConfig, opening_entry: bool) -> Decimal:
    if strategy.market != "KR" or not opening_entry:
        return Decimal("1")
    if korea_directional_pair_mode(strategy):
        # Directional sizing already applies the opening-session limit through
        # ``position_size_multiplier_for_candidate``. Applying it again here
        # would square the intended starter allocation.
        return Decimal("1")
    return min(Decimal("1"), decimal_env("PAPER_KR_OPENING_POSITION_MULTIPLIER", "0.5"))


def stop_guard_state(account_id: str) -> dict[str, Any]:
    if account_id not in STOP_GUARD_STATE:
        STOP_GUARD_STATE[account_id] = {
            "cooldown_until": {},
            "stop_events": defaultdict(deque),
            "day_bans": set(),
            "account_stop_events": deque(),
            "pause_until": None,
        }
    return STOP_GUARD_STATE[account_id]


def korea_rebound_confirmation_allowed(
    strategy: StrategyConfig,
    candidate: Candidate,
    current_time: datetime,
    market_context: dict[str, Any],
) -> bool:
    """Require two stable observations before a bearish inverse re-entry.

    ``confirmed_5m`` is computed from a single completed bar. Requiring the
    next strategy cycle to confirm the same positive momentum prevents a
    one-bar bounce from immediately reopening a position that was just
    stopped. The state is deliberately in-memory and resets with a new
    trading day/process.
    """
    if (
        strategy.market != "KR"
        or str(market_context.get("local_regime") or "").lower() != "bearish"
        or candidate.symbol not in KOREA_INDEX_INVERSE_SYMBOLS
    ):
        return True
    key = (strategy.account_id, candidate.symbol)
    state = KR_REBOUND_CONFIRMATION_STATE.setdefault(key, {"count": 0, "first_seen": None, "last_seen": None})
    confirmed = bool(candidate.metrics.get("confirmed_5m"))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    if not confirmed or momentum_5m <= 0 or momentum_15m < Decimal("-0.50"):
        state.update({"count": 0, "first_seen": None, "last_seen": None})
        return False
    last_seen = state.get("last_seen")
    if last_seen is None or current_time - last_seen > timedelta(seconds=60):
        state["count"] = 1
        state["first_seen"] = current_time
    else:
        state["count"] = int(state.get("count") or 0) + 1
    state["last_seen"] = current_time
    required_cycles = max(1, int(decimal_env("PAPER_KR_REBOUND_CONFIRMATION_CYCLES", "2")))
    required_seconds = max(
        0,
        int(decimal_env("PAPER_KR_REBOUND_CONFIRMATION_MIN_SECONDS", "15")),
    )
    first_seen = state.get("first_seen") or current_time
    return bool(
        int(state["count"]) >= required_cycles
        and current_time - first_seen >= timedelta(seconds=required_seconds)
    )


def us_sector_group(symbol: str, metadata: dict[str, Any] | None = None) -> str:
    details = metadata or {}
    normalized = symbol.strip().upper()
    industry = str(details.get("industry") or _US_INDUSTRY_BY_SYMBOL.get(normalized) or "").strip()
    sector = str(details.get("sector") or _US_SECTOR_BY_SYMBOL.get(normalized) or "").strip()
    if "semiconductor" in industry.lower() or normalized in {"SOXL", "SOXS"}:
        return "Semiconductors"
    return sector


def entry_blocked_by_stop_guard(
    strategy: StrategyConfig,
    symbol: str,
    current_time: datetime,
    metadata: dict[str, Any] | None = None,
) -> bool:
    if not stop_guard_enabled(strategy):
        return False
    state = stop_guard_state(strategy.account_id)
    cooldown_until = state["cooldown_until"].get(symbol)
    if cooldown_until is not None and current_time < cooldown_until:
        return True
    if paper_data_collection_mode(strategy):
        return False
    if automatic_strategy_halts_disabled(current_time, strategy):
        # Keep the per-symbol cooldown above, but temporarily bypass broader
        # account, sector and day-ban pauses so strategies keep collecting.
        return False
    if strategy.market == "US":
        sector_group = us_sector_group(symbol, metadata)
        sector_pause_until = US_SECTOR_PAUSE_UNTIL.get(sector_group)
        if sector_group and sector_pause_until is not None and current_time < sector_pause_until:
            return True
    pause_until = state.get("pause_until")
    if pause_until is not None and current_time < pause_until:
        return True
    return (symbol, current_time.date()) in state["day_bans"]


def record_stop_loss_guard(
    strategy: StrategyConfig,
    symbol: str,
    current_time: datetime,
    metadata: dict[str, Any] | None = None,
) -> None:
    if not stop_guard_enabled(strategy):
        return
    state = stop_guard_state(strategy.account_id)
    state["cooldown_until"][symbol] = current_time + timedelta(minutes=stop_reentry_cooldown_minutes(strategy))
    if paper_data_collection_mode(strategy):
        return
    events = state["stop_events"][symbol]
    events.append(current_time)
    cutoff = current_time - timedelta(minutes=DAYBAN_STOP_WINDOW_MINUTES)
    while events and events[0] < cutoff:
        events.popleft()
    if len(events) >= DAYBAN_STOP_COUNT:
        state["day_bans"].add((symbol, current_time.date()))
    account_events = state["account_stop_events"]
    account_events.append(current_time)
    if strategy.market == "US":
        account_window = data_collection_minutes("PAPER_US_STRATEGY_STOP_WINDOW_MINUTES", 30)
        account_cutoff = current_time - timedelta(minutes=account_window)
        while account_events and account_events[0] < account_cutoff:
            account_events.popleft()
        if len(account_events) >= 2:
            pause_minutes = data_collection_minutes("PAPER_US_STRATEGY_PAUSE_MINUTES", 30)
            state["pause_until"] = current_time + timedelta(minutes=pause_minutes)
            account_events.clear()

        sector_group = us_sector_group(symbol, metadata)
        if sector_group:
            sector_events = US_SECTOR_STOP_EVENTS[sector_group]
            sector_events.append(current_time)
            sector_window = data_collection_minutes("PAPER_US_SECTOR_STOP_WINDOW_MINUTES", 30)
            sector_cutoff = current_time - timedelta(minutes=sector_window)
            while sector_events and sector_events[0] < sector_cutoff:
                sector_events.popleft()
            if len(sector_events) >= 2:
                sector_pause = data_collection_minutes("PAPER_US_SECTOR_PAUSE_MINUTES", 60)
                US_SECTOR_PAUSE_UNTIL[sector_group] = current_time + timedelta(minutes=sector_pause)
                sector_events.clear()
    else:
        while len(account_events) > 2:
            account_events.popleft()
        if strategy.name == CONSERVATIVE_STRATEGY_NAME and len(account_events) >= 2:
            state["pause_until"] = current_time + timedelta(minutes=CONSERVATIVE_PAUSE_MINUTES)
            account_events.clear()


def record_exit_cooldown(strategy: StrategyConfig, symbol: str, current_time: datetime) -> None:
    if stop_guard_enabled(strategy):
        stop_guard_state(strategy.account_id)["cooldown_until"][symbol] = current_time + timedelta(
            minutes=reentry_cooldown_minutes(strategy)
        )


def target_notional_for_symbol(symbol: str, equity: Decimal, strategy: StrategyConfig) -> Decimal:
    fraction = strategy.target_fraction
    if stop_guard_enabled(strategy) and symbol in HIGH_RISK_CUSTOM_SYMBOLS:
        fraction = min(fraction, HIGH_RISK_TARGET_FRACTION)
    if symbol in US_SINGLE_STOCK_ETF_SYMBOLS:
        fraction = min(
            fraction,
            decimal_env("PAPER_US_SINGLE_STOCK_ETF_MAX_FRACTION", str(SINGLE_STOCK_ETF_TARGET_FRACTION)),
        )
    if strategy.name == CONSERVATIVE_STRATEGY_NAME and symbol in LEVERAGED_SYMBOLS:
        fraction = min(
            fraction,
            decimal_env(
                "PAPER_US_CONSERVATIVE_LEVERAGED_FRACTION",
                str(CONSERVATIVE_LEVERAGED_FRACTION),
            ),
        )
    return (equity * fraction).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)


def automatic_order_notional_cap(market: str) -> Decimal:
    """Keep automatic paper intents within the configured broker order cap.

    The paper engine records an intent before the Kiwoom mock executor submits
    it.  If the engine plans a larger order than the executor accepts, the
    executor has to roll the intent back and the next cycle immediately emits
    another one.  Capping the automatic budget at the broker limit prevents
    that reject/rollback loop while leaving user-initiated full-buy requests
    unchanged.
    """
    market_code = str(market or "").upper()
    if market_code == "KR":
        return decimal_env("PAPER_KR_AUTO_ORDER_MAX_NOTIONAL", "20000000")
    if market_code == "US":
        # Match the Kiwoom US mock executor's per-order ceiling by default.
        # A zero cap would quantize every automatic order to zero and make
        # otherwise eligible candidates appear to be idle.
        return decimal_env("PAPER_US_AUTO_ORDER_MAX_NOTIONAL", "20000")
    return Decimal("0")


def cap_automatic_order_notional(
    notional: Decimal,
    market: str,
    cash: Decimal | None = None,
) -> Decimal:
    cap = automatic_order_notional_cap(market)
    if str(market or "").upper() == "KR" and cash is not None:
        # A broker order remains SUBMITTED until its fill is observed.  Do
        # not spend on margin again while that earlier automatic intent is
        # still unsettled; otherwise local paper cash can go negative before
        # the broker has any sellable inventory.
        cash_budget = max(Decimal("0"), cash * (Decimal("1") - CASH_RESERVE_FRACTION))
        cap = min(cap, cash_budget) if cap > 0 else cash_budget
    if cap <= 0:
        return Decimal("0")
    return min(notional, cap).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)


def cap_korea_directional_notional(
    notional: Decimal,
    strategy: StrategyConfig,
    broker_cash: Decimal | None,
) -> Decimal:
    if not korea_directional_pair_mode(strategy):
        return notional
    if broker_cash is None:
        return Decimal("0")
    broker_budget = max(Decimal("0"), broker_cash * (Decimal("1") - CASH_RESERVE_FRACTION))
    return min(notional, broker_budget).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)


def paper_equity(account: dict[str, Any], positions: list[dict[str, Any]], latest: dict[str, Decimal]) -> Decimal:
    equity = Decimal(str(account["cash"]))
    for position in positions:
        price = latest.get(position["symbol"], Decimal(str(position["avg_entry"])))
        equity += Decimal(str(position["qty"])) * price
    return equity


def rank_candidates(
    sink: PostgresSink,
    symbols: list[str],
    market: str = "US",
    reference: datetime | None = None,
) -> list[Candidate]:
    global _RANK_CANDIDATE_CACHE
    current = reference or now()
    opening_bucket = current.astimezone(KST).strftime("%Y%m%d%H%M") if market.upper() == "KR" and korea_opening_window(current) else ""
    fingerprint = (market.upper(), tuple(symbols), opening_bucket)
    cached = _RANK_CANDIDATE_CACHE
    cache_seconds = rank_candidate_cache_seconds(market, opening_bucket)
    if reference is None and cached and time.monotonic() - cached[0] < cache_seconds and cached[1] == fingerprint:
        return list(cached[2])
    candidates = []
    korean_bars: dict[str, list[dict[str, Any]]] = {}
    if market.upper() == "KR":
        korean_bars = sink.bars_many([parse_symbol_item(item)[0] for item in symbols], limit=480)
    for item in symbols:
        symbol, exchange = parse_symbol_item(item)
        all_points = (
            korean_bars.get(symbol, [])
            if market.upper() == "KR"
            else sink.bars(symbol, limit=1200 if symbol in {"QQQ", "SPY"} else 480)
        )
        points = recent_points(all_points, minutes=60, reference=current)
        metrics = score_points(points)
        metrics["confirmed_5m"] = completed_five_minute_confirmation(points, current)
        if market.upper() == "KR":
            metrics.update(korea_opening_metrics(all_points, current))
            metrics["universe_role"] = korea_universe_role(symbol)
        else:
            metrics.update(us_regular_session_metrics(all_points, current))
            metrics["sector"] = _US_SECTOR_BY_SYMBOL.get(symbol, "")
            metrics["industry"] = _US_INDUSTRY_BY_SYMBOL.get(symbol, "")
            metrics["sector_stop_group"] = us_sector_group(symbol, metrics)
            if symbol in US_SINGLE_STOCK_ETF_DETAILS:
                details = US_SINGLE_STOCK_ETF_DETAILS[symbol]
                metrics.update(
                    instrument_type="single_stock_etf",
                    underlying=details["underlying"],
                    direction=details["direction"],
                    daily_target=details["daily_target"],
                    leveraged=True,
                )
        if metrics.get("last") is None:
            continue
        payload = {"symbol": symbol, "exchange": exchange, "points": len(points), **metrics}
        candidates.append(
            Candidate(
                symbol=symbol,
                exchange=exchange,
                signal=str(metrics["signal"]),
                score=Decimal(str(metrics["score"])),
                last=Decimal(str(metrics["last"])),
                metrics=payload,
            )
        )
    ranked = sorted(candidates, key=lambda candidate: candidate_sort_key(candidate, market), reverse=True)
    if reference is None:
        _RANK_CANDIDATE_CACHE = (time.monotonic(), fingerprint, ranked)
    return list(ranked)


def korea_opening_window(reference: datetime | None = None) -> bool:
    current = (reference or now()).astimezone(KST)
    if current.weekday() >= 5:
        return False
    minutes = current.hour * 60 + current.minute
    return 9 * 60 <= minutes < KOREA_OPENING_END_MINUTES


def korea_opening_direction_override(reference: datetime | None = None) -> str | None:
    """Return a date-scoped pre-open bias without leaking it into later days."""
    current = (reference or now()).astimezone(KST)
    direction = os.getenv("PAPER_KR_OPENING_DIRECTION_OVERRIDE", "").strip().lower()
    if direction not in {"bullish", "bearish"}:
        return None
    configured_date = os.getenv("PAPER_KR_OPENING_DIRECTION_OVERRIDE_DATE", "").strip()
    if configured_date and configured_date != current.date().isoformat():
        return None
    return direction


def korea_session_phase(reference: datetime | None = None) -> str:
    current = (reference or now()).astimezone(KST)
    minutes = current.hour * 60 + current.minute
    afternoon_start = int(decimal_env("PAPER_KR_AFTERNOON_REDUCED_START_MINUTES", "720"))
    if 9 * 60 <= minutes < KOREA_OPENING_END_MINUTES:
        return "opening"
    if KOREA_OPENING_END_MINUTES <= minutes < afternoon_start:
        return "morning-confirmed"
    if afternoon_start <= minutes < 15 * 60 + 20:
        return "afternoon-reduced"
    return "closed"


def korea_session_position_multiplier(
    reference: datetime | None = None,
    *,
    high_conviction: bool = False,
) -> Decimal:
    """Size new KR risk by session, keeping the afternoon deliberately small."""
    phase = korea_session_phase(reference)
    if phase == "opening":
        value = decimal_env("PAPER_KR_OPENING_POSITION_MULTIPLIER", "0.35")
    elif phase == "morning-confirmed":
        value = decimal_env("PAPER_KR_CONFIRMED_POSITION_MULTIPLIER", "0.75")
    elif phase == "afternoon-reduced":
        env_name = (
            "PAPER_KR_AFTERNOON_EXCEPTION_POSITION_MULTIPLIER"
            if high_conviction
            else "PAPER_KR_AFTERNOON_POSITION_MULTIPLIER"
        )
        value = decimal_env(env_name, "0.65" if high_conviction else "0.35")
    else:
        value = Decimal("1")
    return min(Decimal("1"), max(Decimal("0.10"), value))


def korea_high_conviction_directional_candidate(
    candidate: Candidate,
    market_context: dict[str, Any],
) -> bool:
    """Require local trend, index and foreign flow to agree before sizing up."""
    if candidate.symbol not in KOREA_DIRECTIONAL_SYMBOLS or not candidate.metrics.get("confirmed_5m"):
        return False
    if str(market_context.get("risk_level") or "normal") == "high":
        return False
    local_regime = str(market_context.get("local_regime") or "mixed")
    side = korea_directional_side(local_regime, market_context)
    if side == "bullish" and candidate.symbol not in KOREA_DIRECTIONAL_LEVERAGED_SYMBOLS:
        return False
    if side == "bearish" and candidate.symbol not in KOREA_DIRECTIONAL_INVERSE_SYMBOLS:
        return False
    if side not in {"bullish", "bearish"}:
        return False
    trend = Decimal(str(candidate.metrics.get("trend_60m") or 0))
    momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    if (
        trend < decimal_env("PAPER_KR_SCALE_MIN_TREND_60M", "0.35")
        or momentum_15m < decimal_env("PAPER_KR_SCALE_MIN_MOMENTUM_15M", "0.15")
        or not Decimal("0.05") <= momentum_5m <= decimal_env("PAPER_KR_SCALE_MAX_MOMENTUM_5M", "1.50")
        or candidate.metrics.get("above_session_vwap") is False
    ):
        return False
    index_context = market_context.get("korea_index") or {}
    kospi_change = decimal_or_none(index_context.get("kospi_change_pct"))
    foreign_flow = decimal_or_none(index_context.get("kospi_foreign_flow"))
    min_index_move = decimal_env("PAPER_KR_SCALE_MIN_INDEX_MOVE_PCT", "0.50")
    if kospi_change is None or foreign_flow is None:
        return False
    return bool(
        (side == "bullish" and kospi_change >= min_index_move and foreign_flow > 0)
        or (side == "bearish" and kospi_change <= -min_index_move and foreign_flow < 0)
    )


def korea_opening_metrics(points: list[dict[str, Any]], reference: datetime | None = None) -> dict[str, Any]:
    current = (reference or now()).astimezone(KST)
    session_start = current.replace(hour=9, minute=0, second=0, microsecond=0)
    prior: list[tuple[datetime, Decimal]] = []
    session: list[tuple[datetime, Decimal]] = []
    for point in points:
        raw_time = point.get("time")
        raw_price = point.get("price")
        if raw_time is None or raw_price is None:
            continue
        try:
            point_time = datetime.fromisoformat(str(raw_time))
            point_price = Decimal(str(raw_price))
        except (ValueError, TypeError):
            continue
        if point_time.tzinfo is None:
            point_time = point_time.replace(tzinfo=KST)
        point_time = point_time.astimezone(KST)
        if point_time < session_start:
            prior.append((point_time, point_price))
        elif point_time <= current + timedelta(minutes=1):
            session.append((point_time, point_price))
    prior.sort(key=lambda row: row[0])
    session.sort(key=lambda row: row[0])
    if not prior or not session:
        return {
            "opening_ready": False,
            "opening_gap_pct": None,
            "opening_move_pct": None,
            "opening_points": len(session),
        }
    prior_close = prior[-1][1]
    opening_price = session[0][1]
    latest_time, latest_price = session[-1]
    age_seconds = (current - latest_time).total_seconds()
    ready = -60 <= age_seconds <= 120 and prior_close > 0 and opening_price > 0
    gap = ((opening_price / prior_close) - Decimal("1")) * Decimal("100") if prior_close > 0 else None
    move = ((latest_price / opening_price) - Decimal("1")) * Decimal("100") if opening_price > 0 else None
    return {
        "opening_ready": ready,
        "opening_gap_pct": round(float(gap), 3) if gap is not None else None,
        "opening_move_pct": round(float(move), 3) if move is not None else None,
        "opening_points": len(session),
        "opening_price": float(opening_price),
        "prior_close": float(prior_close),
        "opening_last_time": latest_time.isoformat(),
    }


def is_korea_opening_entry_candidate(
    candidate: Candidate,
    strategy: StrategyConfig,
    market_context: dict[str, Any],
    reference: datetime | None = None,
) -> bool:
    if strategy.market != "KR" or not korea_opening_window(reference) or not market_context.get("opening_mode"):
        return False
    direction = str(market_context.get("direction") or "neutral")
    expected_symbols = KOREA_OPENING_INVERSE_SYMBOLS if direction == "bearish" else KOREA_OPENING_LONG_SYMBOLS
    if direction not in {"bullish", "bearish"} or candidate.symbol not in expected_symbols:
        return False
    metrics = candidate.metrics
    if not metrics.get("opening_ready"):
        return False
    gap = Decimal(str(metrics.get("opening_gap_pct") or 0))
    move = Decimal(str(metrics.get("opening_move_pct") or 0))
    # Wait for a live Korean print, reject a large gap chase, and require that
    # the selected directional instrument is not immediately fading.
    return Decimal("-1.50") <= gap <= Decimal("3.00") and move >= Decimal("-0.35")


def completed_five_minute_confirmation(points: list[dict[str, Any]], reference: datetime | None = None) -> bool:
    """Confirm entry momentum using only fully closed five-minute buckets."""
    current = (reference or now()).astimezone(KST)
    current_bucket = current.replace(minute=(current.minute // 5) * 5, second=0, microsecond=0)
    closes: dict[datetime, float] = {}
    for point in points:
        raw_time = point.get("time")
        if raw_time is None or point.get("price") is None:
            continue
        try:
            ts = datetime.fromisoformat(str(raw_time))
        except ValueError:
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=KST)
        ts = ts.astimezone(KST)
        bucket = ts.replace(minute=(ts.minute // 5) * 5, second=0, microsecond=0)
        if bucket < current_bucket:
            closes[bucket] = float(point["price"])
    values = [closes[key] for key in sorted(closes)]
    if len(values) < 5:
        return False
    fast = sum(values[-3:]) / 3
    slow = sum(values[-5:]) / 5
    return values[-1] > values[-2] and fast > slow


def us_regular_session_metrics(
    points: list[dict[str, Any]],
    reference: datetime | None = None,
) -> dict[str, Any]:
    current = (reference or now()).astimezone(ET)
    session_start = current.replace(hour=9, minute=30, second=0, microsecond=0)
    current_bucket = current.replace(minute=(current.minute // 5) * 5, second=0, microsecond=0)
    previous_regular: list[tuple[datetime, Decimal]] = []
    current_regular: list[tuple[datetime, Decimal, Decimal, Decimal]] = []
    regular_buckets: set[datetime] = set()
    for point in points:
        raw_time = point.get("time")
        raw_price = point.get("price")
        if raw_time is None or raw_price is None:
            continue
        try:
            point_time = datetime.fromisoformat(str(raw_time))
            point_price = Decimal(str(raw_price))
            point_open = Decimal(str(point.get("open") if point.get("open") is not None else raw_price))
            point_volume = Decimal(str(point.get("volume") or 0))
        except (ValueError, TypeError, ArithmeticError):
            continue
        if point_time.tzinfo is None:
            point_time = point_time.replace(tzinfo=KST)
        point_time = point_time.astimezone(ET)
        minutes = point_time.hour * 60 + point_time.minute
        if not 9 * 60 + 30 <= minutes < 16 * 60:
            continue
        if point_time.date() < current.date():
            previous_regular.append((point_time, point_price))
        elif point_time.date() == current.date() and point_time <= current + timedelta(minutes=1):
            current_regular.append((point_time, point_open, point_price, max(Decimal("0"), point_volume)))
            bucket = point_time.replace(minute=(point_time.minute // 5) * 5, second=0, microsecond=0)
            if session_start <= bucket < current_bucket:
                regular_buckets.add(bucket)
    previous_regular.sort(key=lambda row: row[0])
    current_regular.sort(key=lambda row: row[0])
    previous_close = previous_regular[-1][1] if previous_regular else None
    session_open = current_regular[0][1] if current_regular else None
    session_last = current_regular[-1][2] if current_regular else None
    vwap_volume = sum((row[3] for row in current_regular), Decimal("0"))
    session_vwap = (
        sum((row[2] * row[3] for row in current_regular), Decimal("0")) / vwap_volume
        if vwap_volume > 0
        else None
    )

    def change_pct(last: Decimal | None, base: Decimal | None) -> float | None:
        if last is None or base is None or base <= 0:
            return None
        return round(float(((last / base) - Decimal("1")) * Decimal("100")), 3)

    return {
        "regular_session_5m_ready": bool(regular_buckets),
        "session_change_pct": change_pct(session_last, previous_close),
        "open_change_pct": change_pct(session_last, session_open),
        "previous_close": float(previous_close) if previous_close is not None else None,
        "session_open": float(session_open) if session_open is not None else None,
        "session_vwap": round(float(session_vwap), 6) if session_vwap is not None else None,
        "above_session_vwap": session_last >= session_vwap if session_last is not None and session_vwap is not None else None,
    }


def resolve_symbols(sink: PostgresSink, symbols: list[str], strategy: StrategyConfig | None = None) -> list[str]:
    global _US_SECTOR_BY_SYMBOL, _US_INDUSTRY_BY_SYMBOL
    if symbols and not (len(symbols) == 1 and symbols[0].upper() in {"AUTO", "ALL", *SCREENER_SYMBOLS}):
        return symbols
    if symbols and len(symbols) == 1 and symbols[0].upper() in SCREENER_SYMBOLS:
        try:
            if symbols[0].upper() in KOREA_TOP_GAINERS_SYMBOLS:
                cache_key = ("KR", symbols[0].upper())
                cached = _RESOLVED_SYMBOL_CACHE.get(cache_key)
                cache_seconds = float_env("PAPER_KR_UNIVERSE_REFRESH_SECONDS", KR_UNIVERSE_CACHE_SECONDS)
                if cached and time.monotonic() - cached[0] < cache_seconds:
                    return list(cached[1])
                rows = fetch_korea_top_gainers(limit=30)
                symbols_with_exchange = [f"{row['symbol']}:{row['exchange']}" for row in rows]
                symbols_with_exchange += [f"{row['symbol']}:{row['exchange']}" for row in KOREA_FIXED_TARGETS]
                resolved = unique_symbols(symbols_with_exchange)
                _RESOLVED_SYMBOL_CACHE[cache_key] = (time.monotonic(), list(resolved))
                return resolved
            if symbols[0].upper() in LARGECAP_GAINERS_SYMBOLS:
                rows = fetch_largecap_top_gainers(limit=10)
                return [f"{symbol}:KIWOOM_US" for symbol in unique_symbols([row["symbol"] for row in rows] + list(FORCED_US_TARGET_SYMBOLS))]
            if symbols[0].upper() in MARKETCAP_TOP_SYMBOLS:
                market_cap, semiconductors = fetch_marketcap_semiconductor_symbols()
                rows = market_cap + semiconductors
                custom_symbols = read_custom_symbols() if uses_custom_symbols(strategy) else []
                return [f"{symbol}:KIWOOM_US" for symbol in unique_symbols([row["symbol"] for row in rows] + list(FORCED_US_TARGET_SYMBOLS) + custom_symbols)]
            if symbols[0].upper() in SP500_SYMBOLS:
                rows = fetch_sp500_constituents()
                _US_SECTOR_BY_SYMBOL.update(
                    {
                        str(row["symbol"]).upper(): str(row.get("sector") or "")
                        for row in rows
                        if row.get("symbol")
                    }
                )
                _US_INDUSTRY_BY_SYMBOL.update(
                    {
                        str(row["symbol"]).upper(): str(row.get("industry") or "")
                        for row in rows
                        if row.get("symbol")
                    }
                )
                base_symbols = [
                    f"{row['symbol']}:{row.get('exchange_code') or 'KIWOOM_US'}"
                    for row in rows
                    if row.get("symbol")
                ]
                existing = {parse_symbol_item(item)[0] for item in base_symbols}
                base_symbols += [
                    f"{symbol}:KIWOOM_US"
                    for symbol in FORCED_US_TARGET_SYMBOLS
                    if symbol not in existing
                ]
                return unique_symbols(base_symbols + list(US_WATCH_ONLY_SYMBOLS))
            if symbols[0].upper() in SEMICONDUCTOR_TOP_SYMBOLS:
                rows = fetch_top_semiconductor_symbols()
                return [f"{row['symbol']}:{row['exchange']}" for row in rows]
            if symbols[0].upper() in SECTOR_GAINERS_SYMBOLS:
                rows = fetch_top_sector_symbols()
                return [f"{row['symbol']}:{row['exchange']}" for row in rows]
            else:
                rows = fetch_us_top_gainers(limit=10)
            return [f"{row['symbol']}:{row['exchange']}" for row in rows]
        except Exception:
            pass
    return [f"{row['symbol']}:{row['exchange']}" for row in sink.latest_ticks(None)]


def uses_custom_symbols(strategy: StrategyConfig | None = None) -> bool:
    return strategy is None or strategy.name == "scalp-fast"


def candidate_sort_key(candidate: Candidate, market: str = "US") -> tuple[Decimal, ...]:
    return market_candidate_sort_key(market, candidate.metrics, candidate.score)


def strategy_candidate_sort_key(candidate: Candidate, strategy: StrategyConfig) -> tuple[Decimal, ...]:
    """Rank the same live universe with a genuinely strategy-specific preference."""
    metrics = candidate.metrics
    trend = Decimal(str(metrics.get("trend_60m") or -999))
    momentum_15m = Decimal(str(metrics.get("momentum_15m") or -999))
    momentum_5m = Decimal(str(metrics.get("momentum_5m") or -999))
    volume_spike = Decimal(str(metrics.get("volume_spike") or 0))
    volatility = Decimal(str(metrics.get("volatility_60m") or 999))
    if strategy.name == KOREA_DIRECTIONAL_STRATEGY_NAME:
        return momentum_15m, momentum_5m, trend, volume_spike, -volatility, candidate.score
    if strategy.name == "scalp-fast":
        return momentum_5m, momentum_15m, volume_spike, -volatility, candidate.score
    if strategy.name == "trend-protect":
        return trend, momentum_15m, momentum_5m, -volatility, candidate.score
    if strategy.name == CONSERVATIVE_STRATEGY_NAME:
        return -volatility, trend, momentum_15m, candidate.score
    if strategy.name == "volume-breakout":
        return volume_spike, momentum_5m, momentum_15m, trend, candidate.score
    return candidate_sort_key(candidate, strategy.market)


def korea_universe_role(symbol: str) -> str:
    """Classify a Korean target for allocation and status reporting."""
    normalized = str(symbol or "").upper()
    if normalized in INVERSE_SYMBOLS:
        return "hedge"
    if normalized in {str(row.get("symbol") or "").upper() for row in KOREA_FIXED_TARGETS}:
        return "core"
    return "momentum"


def stop_loss_pct_for(symbol: str, strategy: StrategyConfig | None = None) -> Decimal:
    configured = strategy.stop_loss_pct if strategy else STOP_LOSS_PCT
    if strategy and strategy.name == KOREA_DIRECTIONAL_STRATEGY_NAME:
        return configured
    if strategy and strategy.name == CONSERVATIVE_STRATEGY_NAME:
        return configured
    if strategy and strategy.market == "US":
        return configured
    return max(LEVERAGED_STOP_LOSS_PCT, configured) if symbol in LEVERAGED_SYMBOLS else configured


def position_stop_loss_pct(position: dict[str, Any], strategy: StrategyConfig) -> Decimal:
    snapshot = position.get("strategy_snapshot") or {}
    override = snapshot.get("manual_stop_loss_pct")
    if override not in (None, ""):
        try:
            return max(Decimal("0.003"), min(Decimal("0.05"), Decimal(str(override))))
        except (ArithmeticError, ValueError):
            pass
    return stop_loss_pct_for(position["symbol"], strategy)


def hard_stop_triggered(position: dict[str, Any], price: Decimal, strategy: StrategyConfig) -> bool:
    if strategy.market == "US" and us_overnight_hold_enabled(position.get("symbol", ""), strategy):
        # TSLA is an explicitly user-selected overnight position.  It may
        # still be reduced by profit/trailing rules, but a loss alone must not
        # force a liquidation while the user is carrying it overnight.
        return False
    entry = Decimal(str(position["avg_entry"]))
    stop_loss_pct = position_stop_loss_pct(position, strategy)
    return price <= entry * (Decimal("1") - stop_loss_pct)


def conservative_daily_loss_halt(store: PaperStore, strategy: StrategyConfig, reference: datetime) -> bool:
    if daily_halts_disabled(reference, strategy):
        return False
    if strategy.daily_loss_limit_pct is None:
        return False
    account = store.account()
    starting_cash = Decimal(str(account.get("starting_cash") or 0))
    if starting_cash <= 0:
        return False
    return store.daily_realized_pnl(reference, strategy.market) <= -(starting_cash * strategy.daily_loss_limit_pct)


def strategy_equity_loss_halt(
    store: PaperStore,
    strategy: StrategyConfig,
    reference: datetime,
    positions: list[dict[str, Any]],
    latest_prices: dict[str, Decimal],
) -> bool:
    """Stop new risk when realized plus unrealized daily loss reaches the sleeve limit."""
    if daily_halts_disabled(reference, strategy) or strategy.daily_loss_limit_pct is None:
        return False
    baseline = store.daily_start_equity(reference, strategy.market)
    if baseline is None or baseline <= 0:
        return False
    current_equity = paper_equity(store.account(), positions, latest_prices)
    return current_equity <= baseline * (Decimal("1") - strategy.daily_loss_limit_pct)


def daily_halts_disabled(reference: datetime, strategy: StrategyConfig | None = None) -> bool:
    if paper_data_collection_mode(strategy):
        return True
    if automatic_strategy_halts_disabled(reference, strategy):
        return True
    configured = os.getenv("PAPER_DISABLE_HALTS_DATE", "").strip()
    return bool(configured and configured == reference.astimezone(KST).date().isoformat())


def automatic_strategy_halts_disabled(
    reference: datetime,
    strategy: StrategyConfig | None = None,
) -> bool:
    if os.getenv("PAPER_DISABLE_HALTS", "").strip().lower() in {"1", "true", "yes", "on"}:
        return True
    configured_until = os.getenv("PAPER_DISABLE_STRATEGY_HALTS_UNTIL", "").strip()
    if not configured_until:
        return False
    try:
        until = datetime.strptime(configured_until, "%Y-%m-%d").date()
    except ValueError:
        return False
    zone = ET if strategy is not None and strategy.market == "US" else KST
    return reference.astimezone(zone).date() <= until


def can_rebalance(position: dict[str, Any], strategy: StrategyConfig | None = None) -> bool:
    min_hold = strategy.min_hold_minutes if strategy else MIN_HOLD_MINUTES
    opened_at = datetime.fromisoformat(str(position["opened_at"]))
    if opened_at.tzinfo is None:
        opened_at = opened_at.replace(tzinfo=KST)
    return now() - opened_at.astimezone(KST) >= timedelta(minutes=min_hold)


def holding_minutes(position: dict[str, Any], reference: datetime | None = None) -> float:
    opened_at = datetime.fromisoformat(str(position["opened_at"]))
    if opened_at.tzinfo is None:
        opened_at = opened_at.replace(tzinfo=KST)
    return max(0.0, ((reference or now()) - opened_at.astimezone(KST)).total_seconds() / 60)


def manual_exit_lock_active(position: dict[str, Any], reference: datetime | None = None) -> bool:
    """Keep a confirmed user entry from being immediately reversed.

    This is intentionally a short handoff window, not an exemption from risk
    management: hard stops and mandatory session liquidation remain active.
    """
    snapshot = position.get("strategy_snapshot") or {}
    if not snapshot.get("manual"):
        return False
    try:
        configured = int(
            snapshot.get("manual_min_hold_minutes")
            or os.getenv("PAPER_MANUAL_POSITION_MIN_HOLD_MINUTES", "15")
        )
    except (TypeError, ValueError):
        configured = 15
    opened_at = datetime.fromisoformat(str(position["opened_at"]))
    if opened_at.tzinfo is None:
        opened_at = opened_at.replace(tzinfo=KST)
    requested_at = opened_at
    requested_raw = snapshot.get("manual_requested_at")
    if requested_raw:
        try:
            parsed = datetime.fromisoformat(str(requested_raw))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=KST)
            requested_at = max(requested_at, parsed.astimezone(KST))
        except ValueError:
            pass
    elapsed = ((reference or now()) - requested_at.astimezone(KST)).total_seconds() / 60
    return max(0.0, elapsed) < max(0, configured)


def max_holding_elapsed(position: dict[str, Any], strategy: StrategyConfig | None = None) -> bool:
    max_hold = strategy.max_hold_minutes if strategy else MAX_HOLD_MINUTES
    opened_at = datetime.fromisoformat(str(position["opened_at"]))
    if opened_at.tzinfo is None:
        opened_at = opened_at.replace(tzinfo=KST)
    return now() - opened_at.astimezone(KST) >= timedelta(minutes=max_hold)


def position_is_rising(metrics: dict[str, Any]) -> bool:
    trend = Decimal(str(metrics.get("trend_60m") or 0))
    momentum = Decimal(str(metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(metrics.get("momentum_5m") or 0))
    return trend > 0 and momentum > 0 and momentum_5m >= 0


def korea_market_regime(
    candidates: list[Candidate],
    index_context: dict[str, Any] | None = None,
) -> str:
    if index_context:
        kospi_change = decimal_or_none(index_context.get("kospi_change_pct"))
        kosdaq_change = decimal_or_none(index_context.get("kosdaq_change_pct"))
        if kospi_change is not None and kosdaq_change is not None:
            bearish_kospi = decimal_env("PAPER_KR_LIVE_BEARISH_KOSPI_PCT", "-1.50")
            bearish_kosdaq = decimal_env("PAPER_KR_LIVE_BEARISH_KOSDAQ_PCT", "-1.50")
            bullish_kospi = decimal_env("PAPER_KR_LIVE_BULLISH_KOSPI_PCT", "0.80")
            bullish_kosdaq = decimal_env("PAPER_KR_LIVE_BULLISH_KOSDAQ_PCT", "0.30")
            if kospi_change <= bearish_kospi and kosdaq_change <= bearish_kosdaq:
                return "bearish"
            if kospi_change >= bullish_kospi and kosdaq_change >= bullish_kosdaq:
                return "bullish"
            if kosdaq_change <= Decimal("-1.0") or kospi_change <= Decimal("-1.0"):
                return "mixed"
    shock_regime = korea_index_shock_regime(candidates)
    if shock_regime is not None:
        return shock_regime
    usable = [
        candidate
        for candidate in candidates
        if candidate.metrics.get("momentum_5m") is not None
        and candidate.symbol not in LEVERAGED_SYMBOLS
        and candidate.symbol not in INVERSE_SYMBOLS
    ]
    if len(usable) < 10:
        return "mixed"
    rising = sum(
        1 for candidate in usable
        if Decimal(str(candidate.metrics.get("momentum_5m") or 0)) > 0
        and Decimal(str(candidate.metrics.get("momentum_15m") or 0)) > 0
    )
    falling = sum(
        1 for candidate in usable
        if Decimal(str(candidate.metrics.get("momentum_5m") or 0)) < 0
        and Decimal(str(candidate.metrics.get("momentum_15m") or 0)) < 0
    )
    breadth = Decimal(rising) / Decimal(len(usable))
    falling_breadth = Decimal(falling) / Decimal(len(usable))
    median_5m = Decimal(str(statistics.median(float(candidate.metrics.get("momentum_5m") or 0) for candidate in usable)))
    median_15m = Decimal(str(statistics.median(float(candidate.metrics.get("momentum_15m") or 0) for candidate in usable)))
    average_5m = sum((Decimal(str(candidate.metrics.get("momentum_5m") or 0)) for candidate in usable), Decimal("0")) / Decimal(len(usable))
    if breadth >= Decimal("0.60") and median_15m >= Decimal("0.10") and average_5m >= 0:
        return "bullish"
    if falling_breadth >= Decimal("0.60") and median_15m <= Decimal("-0.10") and median_5m < 0:
        return "bearish"
    return "mixed"


def korea_candidate_session_change(candidate: Candidate) -> Decimal | None:
    prior_close = Decimal(str(candidate.metrics.get("prior_close") or 0))
    if prior_close <= 0 or candidate.last <= 0 or candidate.metrics.get("opening_ready") is False:
        return None
    return (candidate.last / prior_close - Decimal("1")) * Decimal("100")


def korea_index_shock_regime(candidates: list[Candidate]) -> str | None:
    by_symbol = {candidate.symbol: candidate for candidate in candidates}
    one_x = by_symbol.get("114800.KS")
    two_x = by_symbol.get("252670.KS")
    one_x_change = korea_candidate_session_change(one_x) if one_x is not None else None
    two_x_change = korea_candidate_session_change(two_x) if two_x is not None else None
    one_x_threshold = max(Decimal("1"), decimal_env("PAPER_KR_INDEX_SHOCK_1X_PCT", "2.0"))
    two_x_threshold = max(Decimal("2"), decimal_env("PAPER_KR_INDEX_SHOCK_2X_PCT", "4.0"))
    if (
        one_x_change is not None
        and one_x_change >= one_x_threshold
    ) or (
        two_x_change is not None
        and two_x_change >= two_x_threshold
    ):
        return "bearish"
    if (
        one_x_change is not None
        and one_x_change <= -one_x_threshold
    ) or (
        two_x_change is not None
        and two_x_change <= -two_x_threshold
    ):
        return "bullish"
    return None


def is_korea_defensive_inverse_candidate(
    candidate: Candidate,
    strategy: StrategyConfig,
    regime: str,
) -> bool:
    if (
        strategy.market != "KR"
        or regime != "bearish"
        or candidate.symbol not in KOREA_INDEX_INVERSE_SYMBOLS
        or not candidate.metrics.get("confirmed_5m")
    ):
        return False
    session_change = korea_candidate_session_change(candidate)
    if session_change is None:
        return False
    threshold_name = (
        "PAPER_KR_INDEX_SHOCK_2X_PCT"
        if candidate.symbol == "252670.KS"
        else "PAPER_KR_INDEX_SHOCK_1X_PCT"
    )
    threshold_default = "4.0" if candidate.symbol == "252670.KS" else "2.0"
    if session_change < decimal_env(threshold_name, threshold_default):
        return False
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    min_rebound = decimal_env("PAPER_KR_DEFENSIVE_INVERSE_MIN_MOMENTUM_5M", "0.05")
    max_rebound = max(
        min_rebound,
        decimal_env("PAPER_KR_DEFENSIVE_INVERSE_MAX_MOMENTUM_5M", "1.50"),
    )
    return min_rebound <= momentum_5m <= max_rebound and momentum_15m >= Decimal("-3.0")


def korea_directional_pair_mode(strategy: StrategyConfig | None = None) -> bool:
    return bool(
        strategy is not None
        and strategy.market == "KR"
        and strategy.name == KOREA_DIRECTIONAL_STRATEGY_NAME
        and env_enabled("PAPER_KR_DIRECTIONAL_PAIR_MODE")
    )


def korea_directional_side(regime: str, market_context: dict[str, Any]) -> str:
    """Resolve one tradable side, using pre-open intelligence only at the open."""
    if market_context.get("opening_mode"):
        opening_direction = str(market_context.get("direction") or "neutral").lower()
        if opening_direction in {"bullish", "bearish"}:
            return opening_direction
    if regime in {"bullish", "bearish"}:
        return regime
    return "neutral"


def is_korea_directional_pair_candidate(
    candidate: Candidate,
    strategy: StrategyConfig,
    regime: str,
    market_context: dict[str, Any],
) -> bool:
    """Admit only the rising member of a confirmed KR leverage/inverse pair."""
    if not korea_directional_pair_mode(strategy) or candidate.symbol not in KOREA_DIRECTIONAL_SYMBOLS:
        return False
    side = korea_directional_side(regime, market_context)
    if side == "bullish" and candidate.symbol not in KOREA_DIRECTIONAL_LEVERAGED_SYMBOLS:
        return False
    if side == "bearish" and candidate.symbol not in KOREA_DIRECTIONAL_INVERSE_SYMBOLS:
        return False
    if side == "neutral" or not candidate.metrics.get("confirmed_5m"):
        return False
    if candidate.signal not in {"HOT", "UP", "REBOUND"}:
        return False
    trend = Decimal(str(candidate.metrics.get("trend_60m") or 0))
    momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    max_momentum_5m = max(
        Decimal("0.50"),
        decimal_env("PAPER_KR_DIRECTIONAL_MAX_MOMENTUM_5M", "3.0"),
    )
    return bool(
        candidate.score >= decimal_env("PAPER_KR_DIRECTIONAL_MIN_SCORE", "5")
        and trend >= decimal_env("PAPER_KR_DIRECTIONAL_MIN_TREND_60M", "0.10")
        and momentum_15m >= decimal_env("PAPER_KR_DIRECTIONAL_MIN_MOMENTUM_15M", "0.05")
        and decimal_env("PAPER_KR_DIRECTIONAL_MIN_MOMENTUM_5M", "0.05")
        <= momentum_5m
        <= max_momentum_5m
        and korea_expected_edge_allowed(candidate, strategy)
    )


def market_defensive_mode(candidates: list[Candidate]) -> bool:
    return korea_market_regime(candidates) == "bearish"


def korea_regime_position_incompatible(symbol: str, regime: str) -> bool:
    is_inverse = symbol in INVERSE_SYMBOLS
    return (regime == "bearish" and not is_inverse) or (regime == "bullish" and is_inverse)


def exclusive_candidates(candidates: list[Candidate]) -> list[Candidate]:
    selected = []
    blocked = set()
    for candidate in candidates:
        if candidate.symbol in blocked:
            continue
        selected.append(candidate)
        for group in EXCLUSIVE_SYMBOL_GROUPS:
            if candidate.symbol in group:
                blocked.update(group - {candidate.symbol})
                break
    return selected


def expand_exclusive_symbols(symbols: set[str]) -> set[str]:
    expanded = set(symbols)
    for group in EXCLUSIVE_SYMBOL_GROUPS:
        if expanded.intersection(group):
            expanded.update(group)
    return expanded


def korea_provisional_up_candidate(candidate: Candidate, strategy: StrategyConfig) -> bool:
    """Allow a small KOSPI continuation entry before a closed 5-minute bar."""
    if (
        not env_enabled("PAPER_KR_PROVISIONAL_UP_ENABLED")
        or strategy.market != "KR"
        or not candidate.symbol.upper().endswith(".KS")
        or candidate.signal != "UP"
        or candidate.metrics.get("confirmed_5m")
    ):
        return False
    trend = Decimal(str(candidate.metrics.get("trend_60m") or 0))
    momentum_15m = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    return bool(
        candidate.score > 0
        and trend >= decimal_env("PAPER_KR_PROVISIONAL_MIN_TREND_60M", "0.15")
        and momentum_15m >= decimal_env("PAPER_KR_PROVISIONAL_MIN_MOMENTUM_15M", "0.15")
        and momentum_5m >= decimal_env("PAPER_KR_PROVISIONAL_MIN_MOMENTUM_5M", "0.10")
    )


def korean_leveraged_instrument(candidate: Candidate) -> bool:
    symbol = candidate.symbol.upper()
    metrics = candidate.metrics
    name = str(metrics.get("instrument_name") or metrics.get("name") or "").strip().upper()
    instrument_type = str(metrics.get("instrument_type") or "").strip().lower()
    if symbol in LEVERAGED_SYMBOLS or bool(metrics.get("leveraged")):
        return True
    if instrument_type in {"leveraged", "single_stock_leveraged_etf"}:
        return True
    compact_name = re.sub(r"[\s_-]+", "", name)
    return any(
        marker in compact_name
        for marker in ("LEVERAGE", "LEVERAGED", "레버리지", "2X", "2배", "1.5X", "1.5배")
    )


def automatic_instrument_entry_allowed(candidate: Candidate, strategy: StrategyConfig) -> bool:
    # The directional sleeve is an allow-list strategy.  Keep this invariant
    # even if a legacy leveraged-entry feature flag is later relaxed.
    if strategy.market == "KR" and strategy.name == KOREA_DIRECTIONAL_STRATEGY_NAME:
        return candidate.symbol.upper() in KOREA_DIRECTIONAL_SYMBOLS
    if strategy.market != "KR" or not env_enabled("PAPER_KR_BLOCK_LEVERAGED_ENTRIES"):
        return True
    if korea_directional_pair_mode(strategy) and candidate.symbol.upper() in KOREA_DIRECTIONAL_SYMBOLS:
        return True
    if candidate.symbol.upper() in KOREA_INDEX_INVERSE_SYMBOLS:
        return True
    return not korean_leveraged_instrument(candidate)


def korea_expected_edge_pct(candidate: Candidate, strategy: StrategyConfig) -> Decimal:
    metrics = candidate.metrics
    trend = Decimal(str(metrics.get("trend_60m") or 0))
    momentum_15m = Decimal(str(metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(metrics.get("momentum_5m") or 0))
    rebound = Decimal(str(metrics.get("rebound_pct") or 0))
    if is_technical_rebound_candidate(candidate):
        return max(rebound, momentum_15m, momentum_5m)
    if strategy.name in {"scalp-fast", "volume-breakout"}:
        return max(momentum_15m, momentum_5m)
    return max(trend, momentum_15m)


def korea_expected_edge_allowed(candidate: Candidate, strategy: StrategyConfig) -> bool:
    metadata = candidate.metrics
    commission = paper_commission_rate(candidate.symbol)
    slippage = paper_slippage_rate(candidate.symbol)
    tax = paper_sell_tax_rate(candidate.symbol, metadata)
    buy_factor = (Decimal("1") + slippage) * (Decimal("1") + commission)
    sell_factor = (Decimal("1") - slippage) * (Decimal("1") - commission - tax)
    if sell_factor <= 0:
        return False
    round_trip_cost_pct = ((buy_factor / sell_factor) - Decimal("1")) * Decimal("100")
    min_net_edge_pct = decimal_env("PAPER_KR_MIN_NET_EDGE_PCT", "0.20")
    configured_floor = decimal_env("PAPER_KR_MIN_EXPECTED_EDGE_PCT", "1.00")
    required_edge_pct = max(configured_floor, round_trip_cost_pct + min_net_edge_pct)
    candidate.metrics["expected_edge_pct"] = float(korea_expected_edge_pct(candidate, strategy))
    candidate.metrics["required_edge_pct"] = float(required_edge_pct)
    return korea_expected_edge_pct(candidate, strategy) >= required_edge_pct


def is_entry_candidate(candidate: Candidate, strategy: StrategyConfig | None = None) -> bool:
    strategy = strategy or StrategyConfig(account_id=ACCOUNT_ID, name="scalp-fast")
    rebound = is_technical_rebound_candidate(candidate)
    if not selection_quality_allowed(candidate, strategy, rebound):
        return False
    provisional_up = korea_provisional_up_candidate(candidate, strategy)
    if candidate.signal == "HOT" or (candidate.signal == "REBOUND" and rebound):
        pass
    elif candidate.signal == "UP" and (
        paper_data_collection_mode(strategy)
        or performance_up_entries_enabled(strategy)
        or provisional_up
    ):
        pass
    elif candidate.signal == "WATCH" and bigtech_watch_entry_enabled(candidate, strategy):
        pass
    elif candidate.signal == "WATCH" and paper_data_collection_mode(strategy):
        pass
    else:
        return False
    trend = Decimal(str(candidate.metrics.get("trend_60m") or 0))
    momentum = Decimal(str(candidate.metrics.get("momentum_15m") or 0))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or 0))
    volume_spike = Decimal(str(candidate.metrics.get("volume_spike") or 0))
    volatility = Decimal(str(candidate.metrics.get("volatility_60m") or 0))
    momentum_5m_ok = strategy.min_momentum_5m is None or momentum_5m >= strategy.min_momentum_5m
    confirmed_5m = (
        bool(candidate.metrics.get("confirmed_5m"))
        or provisional_up
        or us_provisional_entry_allowed(candidate, strategy)
    )
    style_ok = True
    if strategy.market == "US" and strategy.name == "scalp-fast":
        style_ok = (
            momentum_5m >= decimal_env("PAPER_US_SCALP_MIN_MOMENTUM_5M", "0.10")
            and volume_spike >= decimal_env("PAPER_US_SCALP_MIN_VOLUME_SPIKE", "0.90")
        )
    elif strategy.market == "US" and strategy.name == "trend-protect":
        style_ok = (
            trend >= max(strategy.min_trend_60m, decimal_env("PAPER_US_TREND_MIN_TREND_60M", "0.50"))
            and momentum >= max(
                strategy.min_momentum_15m,
                decimal_env("PAPER_US_TREND_MIN_MOMENTUM_15M", "0.15"),
            )
            and momentum_5m >= max(
                strategy.min_momentum_5m or Decimal("0"),
                decimal_env("PAPER_US_TREND_MIN_MOMENTUM_5M", "0.05"),
            )
            and bool(candidate.metrics.get("above_session_vwap"))
        )
    elif strategy.market == "US" and strategy.name == CONSERVATIVE_STRATEGY_NAME:
        style_ok = (
            volatility <= decimal_env("PAPER_US_CONSERVATIVE_MAX_VOLATILITY_60M", "3.0")
            and momentum_5m >= max(strategy.min_momentum_5m or Decimal("0"), Decimal("0.03"))
        )
    elif strategy.name == "volume-breakout":
        style_ok = volume_spike >= Decimal("1.10") and momentum_5m >= Decimal("0.15")
    if rebound:
        min_rebound_trend = signed_decimal_env("PAPER_REBOUND_MIN_TREND_60M_PCT", "-5.0")
        min_rebound_momentum = max(
            Decimal("0.05"),
            min(strategy.min_momentum_15m, decimal_env("PAPER_REBOUND_MIN_MOMENTUM_15M_PCT", "0.10")),
        )
        min_rebound_momentum_5m = max(
            Decimal("0.10"),
            strategy.min_momentum_5m or Decimal("0"),
            decimal_env("PAPER_REBOUND_MIN_MOMENTUM_5M_PCT", "0.10"),
        )
        return bool(
            candidate.score > 0
            and trend >= min_rebound_trend
            and momentum >= min_rebound_momentum
            and momentum_5m >= min_rebound_momentum_5m
            and confirmed_5m
            and style_ok
        )
    return candidate.score > 0 and trend >= strategy.min_trend_60m and momentum >= strategy.min_momentum_15m and momentum_5m_ok and confirmed_5m and style_ok


def entry_reason(candidate: Candidate, strategy: StrategyConfig | None = None) -> str:
    if is_technical_rebound_candidate(candidate):
        return "기술적 반등 · 저점 확인 후 모멘텀 회복"
    if strategy is not None:
        labels = {
            "scalp-fast": "scalp momentum/volume confirmation",
            "trend-protect": "trend VWAP/multi-timeframe confirmation",
            CONSERVATIVE_STRATEGY_NAME: "conservative low-volatility confirmation",
            "volume-breakout": "volume breakout confirmation",
        }
        if strategy.name in labels:
            return labels[strategy.name]
    if candidate.signal in {"HOT", "UP"}:
        return "filtered scalp entry HOT/UP"
    return "filtered WATCH trend/momentum entry"


def parse_symbol_item(item: str) -> tuple[str, str]:
    if ":" in item:
        symbol, exchange = item.split(":", 1)
        return symbol.strip().upper(), exchange.strip().upper()
    return item.strip().upper(), "NAS"


def symbol_matches_market(symbol: str, market: str) -> bool:
    is_korean = symbol.strip().upper().endswith((".KS", ".KQ"))
    return is_korean if market.upper() == "KR" else not is_korean


def filter_symbols_for_market(symbols: list[str], market: str) -> list[str]:
    return [item for item in symbols if symbol_matches_market(parse_symbol_item(item)[0], market)]


def recent_points(
    points: list[dict[str, Any]],
    minutes: int,
    reference: datetime | None = None,
) -> list[dict[str, Any]]:
    cutoff = (reference or now()) - timedelta(minutes=minutes)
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


def score_points(points: list[dict[str, Any]]) -> dict[str, Any]:
    tradable_points = [point for point in points if point.get("price") is not None]
    prices = [float(point["price"]) for point in tradable_points]
    volumes = [float(point.get("volume") or 0) for point in tradable_points]
    if len(prices) < 8:
        return {
            "score": -999.0,
            "signal": "DATA",
            "last": prices[-1] if prices else None,
            "trend_60m": None,
            "momentum_15m": None,
            "momentum_5m": None,
            "volume_spike": None,
            "volatility_60m": None,
            "range_60m": None,
            "technical_rebound": False,
            "rebound_drawdown_pct": None,
            "rebound_pct": None,
            "rebound_score": 0.0,
            "reason": "최근 1시간 분봉 데이터가 부족합니다.",
        }

    last = prices[-1]
    trend_60 = (last / prices[0]) - 1 if prices[0] > 0 else 0.0
    momentum_lookback = min(15, len(prices) - 1)
    momentum_15 = pct_change(prices, momentum_lookback)
    momentum_5 = pct_change(prices, min(5, len(prices) - 1))
    volume_window = volumes[-min(20, len(volumes)) :]
    avg_volume = sum(volume_window) / len(volume_window) if volume_window else 0.0
    volume_spike = volumes[-1] / avg_volume if avg_volume > 0 else 0.0
    returns = [(prices[i] / prices[i - 1]) - 1 for i in range(1, len(prices)) if prices[i - 1] > 0]
    volatility = statistics.stdev(returns) * 100 if len(returns) > 2 else 0.0
    range_pct = ((max(prices) / min(prices)) - 1) * 100 if min(prices) > 0 else 0.0
    short_len = min(5, len(prices))
    long_len = min(20, len(prices))
    sma_short = sum(prices[-short_len:]) / short_len
    sma_long = sum(prices[-long_len:]) / long_len
    rising = last >= sma_short >= sma_long and trend_60 > 0 and momentum_15 > 0
    rebound = technical_rebound_metrics(prices, volumes)

    score = trend_60 * 100 * 4.0 + momentum_15 * 100 * 5.0 + volatility * 1.2 + range_pct * 0.8
    if rebound["technical_rebound"]:
        # A rebound may still be below the 60-minute anchor; give it a
        # distinct score rather than treating it as a failed breakout.
        score += 18.0 + float(rebound["rebound_score"])
    elif not rising:
        score -= 20 + abs(min(trend_60, 0)) * 100

    signal = "WATCH"
    if rebound["technical_rebound"] and score >= 8:
        signal = "REBOUND"
    elif rising and score >= 18:
        signal = "HOT"
    elif rising and score >= 8:
        signal = "UP"
    elif not rising:
        signal = "WAIT"

    reason_parts = [
        "상승 정렬" if last >= sma_short >= sma_long else "이평 정렬 약함",
        f"60분 {trend_60 * 100:.2f}%",
        f"15분 {momentum_15 * 100:.2f}%",
        f"변동 {volatility:.2f}%",
    ]
    if rebound["technical_rebound"]:
        reason_parts.append(f"저점 대비 반등 {float(rebound['rebound_pct']):.2f}%")

    return {
        "score": round(score, 2),
        "signal": signal,
        "last": round(last, 4),
        "trend_60m": round(trend_60 * 100, 3),
        "momentum_15m": round(momentum_15 * 100, 3),
        "momentum_5m": round(momentum_5 * 100, 3),
        "volume_spike": round(volume_spike, 3),
        "volatility_60m": round(volatility, 3),
        "range_60m": round(range_pct, 3),
        "reason": " · ".join(reason_parts),
        "technical_rebound": bool(rebound["technical_rebound"]),
        "rebound_drawdown_pct": round(float(rebound["rebound_drawdown_pct"]), 3),
        "rebound_pct": round(float(rebound["rebound_pct"]), 3),
        "rebound_score": round(float(rebound["rebound_score"]), 3),
    }


def technical_rebound_metrics(prices: list[float], volumes: list[float]) -> dict[str, float | bool]:
    """Detect a defended low followed by a confirmed short-term recovery."""
    empty: dict[str, float | bool] = {
        "technical_rebound": False,
        "rebound_drawdown_pct": 0.0,
        "rebound_pct": 0.0,
        "rebound_score": 0.0,
    }
    if len(prices) < 12:
        return empty
    window = prices[-min(20, len(prices)) :]
    if len(window) < 8:
        return empty
    # Exclude the last two bars from trough selection so a fresh low is not
    # mistaken for a reversal that has already started.
    trough_limit = len(window) - 3
    trough_index = min(range(1, trough_limit + 1), key=lambda index: window[index])
    trough = window[trough_index]
    pre_trough_high = max(window[: trough_index + 1])
    if trough <= 0 or pre_trough_high <= 0:
        return empty
    drawdown_pct = (trough / pre_trough_high - 1.0) * 100.0
    rebound_pct = (prices[-1] / trough - 1.0) * 100.0
    recent_low = min(prices[-5:])
    short_rebound_pct = (prices[-1] / recent_low - 1.0) * 100.0 if recent_low > 0 else 0.0
    momentum_5m = pct_change(prices, min(5, len(prices) - 1)) * 100.0
    volume_window = volumes[-min(20, len(volumes)) :]
    average_volume = sum(volume_window) / len(volume_window) if volume_window else 0.0
    volume_spike = volumes[-1] / average_volume if average_volume > 0 else 0.0
    trough_age = len(window) - 1 - trough_index
    min_drawdown = float(decimal_env("PAPER_REBOUND_MIN_DRAWDOWN_PCT", "1.0"))
    max_drawdown = max(min_drawdown, float(decimal_env("PAPER_REBOUND_MAX_DRAWDOWN_PCT", "12.0")))
    min_rebound = float(decimal_env("PAPER_REBOUND_MIN_RECOVERY_PCT", "0.35"))
    min_short_rebound = float(decimal_env("PAPER_REBOUND_MIN_SHORT_RECOVERY_PCT", "0.10"))
    min_momentum = float(decimal_env("PAPER_REBOUND_MIN_MOMENTUM_5M_PCT", "0.10"))
    confirmed = bool(
        trough_index >= 2
        and 2 <= trough_age <= 15
        and -max_drawdown <= drawdown_pct <= -min_drawdown
        and rebound_pct >= min_rebound
        and short_rebound_pct >= min_short_rebound
        and momentum_5m >= min_momentum
        and prices[-1] >= sum(prices[-3:]) / 3.0
        and volume_spike >= float(decimal_env("PAPER_REBOUND_MIN_VOLUME_SPIKE", "1.0"))
    )
    rebound_score = max(
        0.0,
        min(20.0, abs(drawdown_pct) * 0.8 + rebound_pct * 2.0 + max(0.0, volume_spike - 1.0) * 3.0),
    )
    return {
        "technical_rebound": confirmed,
        "rebound_drawdown_pct": drawdown_pct,
        "rebound_pct": rebound_pct,
        "rebound_score": rebound_score,
    }


def is_technical_rebound_candidate(candidate: Candidate) -> bool:
    return bool(candidate.metrics.get("technical_rebound") and candidate.signal == "REBOUND")


def pct_change(prices: list[float], lookback: int) -> float:
    if len(prices) <= lookback or prices[-lookback] <= 0:
        return 0.0
    return (prices[-1] / prices[-lookback]) - 1


def paper_status_payload(
    store: PaperStore,
    *,
    trade_date: date | None = None,
    market: str | None = None,
) -> dict[str, Any]:
    account = store.account()
    positions = store.open_positions()
    trades = (
        store.trades_for_date(trade_date, market or account.get("market") or "US")
        if trade_date is not None
        else store.latest_trades()
    )
    trades = [
        ({**trade, "account_id": account.get("account_id")} if "account_id" not in trade else trade)
        for trade in trades
    ]
    snapshot = store.latest_snapshot()
    return {
        "time": now().isoformat(),
        "account": account,
        "positions": positions,
        "trades": trades,
        "snapshot": snapshot,
    }


def now() -> datetime:
    return datetime.now(KST)


def market_day_start(reference: datetime, market: str) -> datetime:
    """Return the local market-day boundary represented in the DB timezone."""
    zone = KST if str(market).upper() == "KR" else ET
    local = reference.astimezone(zone)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)


def decimal_value(value: Any) -> float:
    return float(value) if value is not None else 0.0


def position_row(row: list[Any]) -> dict[str, Any]:
    return {
        "account_id": row[0],
        "symbol": row[1],
        "exchange": row[2],
        "qty": decimal_value(row[3]),
        "avg_entry": decimal_value(row[4]),
        "highest_price": decimal_value(row[5]),
        "opened_at": row[6].isoformat(),
        "updated_at": row[7].isoformat(),
        "strategy_snapshot": row[8],
    }


def trade_row(row: list[Any]) -> dict[str, Any]:
    side = str(row[1])
    qty = Decimal(str(row[4] or 0))
    price = Decimal(str(row[5] or 0))
    realized_pnl = Decimal(str(row[8])) if row[8] is not None else None
    snapshot = row[11] if len(row) > 11 and isinstance(row[11], dict) else {}
    entry_price = snapshot.get("entry_price")
    if side == "SELL" and entry_price is None and qty and realized_pnl is not None:
        entry_price = price - (realized_pnl / qty)
    return {
        "time": row[0].isoformat(),
        "side": side,
        "symbol": row[2],
        "exchange": row[3],
        "qty": decimal_value(qty),
        "price": decimal_value(price),
        "entry_price": decimal_value(entry_price) if entry_price is not None else None,
        "exit_price": decimal_value(snapshot.get("exit_price", price)) if side == "SELL" else None,
        "notional": decimal_value(row[6]),
        "cash_after": decimal_value(row[7]),
        "realized_pnl": decimal_value(realized_pnl) if realized_pnl is not None else None,
        "reason": row[9],
        "restriction_exempt": bool(row[10]),
    }


def rebalance_strategy_cash(stores: list[tuple[StrategyConfig, PaperStore]], statuses: dict[str, dict[str, Any]]) -> dict[str, Decimal]:
    """Gradually move idle cash toward better-performing strategy accounts."""
    if not env_enabled("PAPER_STRATEGY_CASH_REBALANCE"):
        return {}
    if len(stores) < 2 or any(strategy.account_id not in statuses for strategy, _ in stores):
        return {}
    rows = []
    for strategy, store in stores:
        status = statuses[strategy.account_id]; account = status["account"]; snapshot = status.get("snapshot") or {}
        equity = Decimal(str(snapshot.get("equity") or account["cash"])); start = Decimal(str(account["starting_cash"])); cash = Decimal(str(account["cash"])); trading_pnl = Decimal(str(account.get("realized_pnl") or 0)) + Decimal(str(snapshot.get("unrealized_pnl") or 0)); ret = trading_pnl / start if start else Decimal("0")
        score = max(Decimal("0.5"), min(Decimal("1.5"), Decimal("1") + ret * Decimal("5")))
        rows.append({"id": strategy.account_id, "store": store, "equity": equity, "cash": cash, "score": score})
    total_equity = sum((row["equity"] for row in rows), Decimal("0")); score_sum = sum((row["score"] for row in rows), Decimal("0"))
    targets = {row["id"]: max(Decimal("0.20"), min(Decimal("0.50"), row["score"] / score_sum)) for row in rows}
    target_sum = sum(targets.values()); targets = {key: value / target_sum for key, value in targets.items()}
    deltas = {row["id"]: (total_equity * targets[row["id"]] - row["equity"]) * Decimal("0.10") for row in rows}
    donors = {row["id"]: min(-deltas[row["id"]], row["cash"]) for row in rows if deltas[row["id"]] < 0 and row["cash"] > 0}
    transfer = sum(donors.values(), Decimal("0")); receivers = {key: value for key, value in deltas.items() if value > 0}
    receiver_sum = sum(receivers.values(), Decimal("0"))
    if transfer <= 0 or receiver_sum <= 0:
        return targets
    changes = {key: -value for key, value in donors.items()}
    changes.update({key: transfer * value / receiver_sum for key, value in receivers.items()})
    conn = stores[0][1].conn; cur = conn.cursor()
    try:
        for account_id, amount in changes.items():
            cur.execute("UPDATE paper_accounts SET cash = cash + %s, updated_at = %s WHERE account_id = %s", (amount, now(), account_id))
    finally:
        cur.close()
    return targets


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run paper trading simulation using realtime DB data.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--database-url", default="")
    parser.add_argument("--symbols", default="SECTOR_GAINERS", help="comma list, AUTO/ALL for DB symbols, SP500, TOP_GAINERS, LARGECAP_GAINERS, MARKETCAP_TOP30, SEMICONDUCTOR_TOP30, KOREA_TOP_GAINERS30, or SECTOR_GAINERS")
    parser.add_argument("--interval", type=float, default=10.0)
    parser.add_argument("--starting-cash", default=str(STARTING_CASH))
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--multi-strategy", action="store_true", help="run all configured strategy accounts in parallel")
    parser.add_argument("--account-id", default=ACCOUNT_ID)
    parser.add_argument("--market", choices=["US", "KR"], default="US")
    args = parser.parse_args(argv)

    load_dotenv(args.env_file)
    database_url = args.database_url or os.getenv("DATABASE_URL", "")
    if not database_url:
        print("error: DATABASE_URL is required", file=sys.stderr)
        return 2

    engine_lock = acquire_paper_engine_lock(database_url, args.market)
    if engine_lock is None:
        print(f"error: paper trader is already running for market={args.market}", file=sys.stderr, flush=True)
        return 3

    symbols = [symbol.strip().upper().replace("-", ".") for symbol in args.symbols.replace(" ", ",").split(",") if symbol.strip()]
    sink = PostgresSink(database_url)
    if args.multi_strategy:
        strategy_cash = Decimal(args.starting_cash)
        strategies = selected_kr_strategies() if args.market == "KR" else STRATEGIES
        stores = [(strategy, PaperStore(database_url, strategy.account_id, connection=sink.conn)) for strategy in strategies]
    else:
        strategy = StrategyConfig(
            account_id=args.account_id,
            name="scalp-fast",
            market=args.market,
            currency="KRW" if args.market == "KR" else "USD",
        )
        strategy_cash = Decimal(args.starting_cash)
        stores = [(strategy, PaperStore(database_url, args.account_id, connection=sink.conn))]

    strategy_cash_by_account = strategy_starting_cash_allocations(
        tuple(strategy for strategy, _store in stores),
        strategy_cash,
        args.market,
    )

    schema_ready = False
    for strategy, store in stores:
        account_cash = strategy_cash_by_account[strategy.account_id]
        if not schema_ready:
            store.ensure_schema()
            schema_ready = True
        if args.reset:
            store.reset_account(account_cash, strategy.market, strategy.currency)
        else:
            store.ensure_account(account_cash, strategy.market, strategy.currency)

    running = True

    def stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    account_labels = ",".join(f"{strategy.account_id}:{strategy.name}" for strategy, _store in stores)
    cash_labels = ",".join(
        f"{account_id}:{cash}" for account_id, cash in strategy_cash_by_account.items()
    )
    print(
        f"paper trader started accounts={account_labels} total_cash={strategy_cash} "
        f"strategy_cash={cash_labels} symbols={','.join(symbols)} interval={args.interval}s"
    )
    last_allocation = 0.0
    last_market_context_update = 0.0
    intelligence_worker: MarketIntelligenceWorker | None = None
    if args.market == "US" and os.getenv("MARKET_INTELLIGENCE_ENABLED", "true").strip().lower() not in {"0", "false", "no", "off"}:
        try:
            refresh_seconds = int(os.getenv("MARKET_INTELLIGENCE_REFRESH_SECONDS", "300"))
        except ValueError:
            refresh_seconds = 300
        intelligence_worker = MarketIntelligenceWorker(refresh_seconds=refresh_seconds)
        intelligence_worker.start()
        print("market intelligence worker started", flush=True)
    try:
        while running:
            cycle_statuses: dict[str, dict[str, Any]] = {}
            for strategy, store in stores:
                try:
                    if not store.trading_enabled() and not paper_liquidation_required(strategy=strategy):
                        continue
                    status = run_once(store, sink, symbols, strategy)
                    cycle_statuses[strategy.account_id] = status
                    if (
                        args.market == "US"
                        and status.get("market_context")
                        and paper_snapshot_allowed(strategy=strategy)
                        and time.monotonic() - last_market_context_update >= 60
                    ):
                        try:
                            raw_context = status["market_context"].get("raw_premarket") or status["market_context"]
                            update_market_context(raw_context)
                            last_market_context_update = time.monotonic()
                        except Exception as exc:
                            print(f"market intelligence cache update error: {exc}", file=sys.stderr, flush=True)
                    snapshot = status.get("snapshot") or {}
                    positions = status.get("positions") or []
                    print(
                        f"{now().strftime('%Y-%m-%d %H:%M:%S KST')} "
                        f"account={strategy.account_id} strategy={strategy.name} "
                        f"equity={snapshot.get('equity')} cash={status['account']['cash']} positions={len(positions)}"
                    )
                except Exception as exc:
                    print(f"paper trader error account={strategy.account_id}: {exc}", file=sys.stderr)
            if args.multi_strategy and time.monotonic() - last_allocation >= 300:
                weights = rebalance_strategy_cash(stores, cycle_statuses)
                if weights:
                    print("strategy allocation " + ", ".join(f"{key}={value * 100:.1f}%" for key, value in weights.items()), flush=True)
                last_allocation = time.monotonic()
            time.sleep(args.interval)
    finally:
        if intelligence_worker is not None:
            intelligence_worker.stop()
        sink.close()
        for _strategy, store in stores:
            store.close()
        release_paper_engine_lock(engine_lock, args.market)
        print("paper trader stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
