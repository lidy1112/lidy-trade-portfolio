from __future__ import annotations

import json
import os
import re
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, time as dt_time, timezone, timedelta
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import pg8000.dbapi

from .client import KiwoomClient, KiwoomError
from .config import KiwoomConfig
from .mock_executor import verify_expected_account
from .us_mock_executor import (
    extract_order_no,
    normalize_exchange,
    normalize_symbol,
    result_rows,
    us_account_snapshot,
)


ET = ZoneInfo("America/New_York")
ACTIVE_ORDER_STATUSES = ("PENDING", "SUBMITTED", "PARTIAL", "FILLED", "UNKNOWN")
_STATUS_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_STATUS_LOCK = threading.Lock()


def _us_open_orders(client: KiwoomClient) -> list[dict[str, Any]]:
    """Return open US orders, treating Kiwoom's empty-result error as empty.

    Kiwoom returns an error response (rather than ``result_list=[]``) when an
    account has no open overseas orders.  That is a normal state for a newly
    connected live account and must not make the whole account dashboard look
    disconnected.
    """
    try:
        return result_rows(client.us_open_orders())
    except KiwoomError as exc:
        message = str(exc)
        if any(token in message for token in ("미체결내역이 없습니다", "주문내역이 없습니다", "no open", "no order")):
            return []
        raise


def _us_orderable_quantity(payload: dict[str, Any]) -> Decimal:
    """Extract the conservative 100%-cash quantity from ust31490.

    When KRW-order service is active Kiwoom returns separate USD and KRW
    orderable quantities.  The broker's total maximum is their sum; if only
    one side is populated, use that side.  Fall back to the 50% fields only
    for brokers/accounts that omit the 100% fields.
    """
    def total(suffix: str) -> Decimal:
        return _decimal(payload.get(f"krw_ord_alowq_{suffix}")) + _decimal(
            payload.get(f"ord_alowq_{suffix}")
        )

    cash_quantity = total("100")
    if cash_quantity > 0:
        return cash_quantity
    return total("50")


def _env_values(path: str | Path) -> dict[str, str]:
    env_path = Path(path)
    if not env_path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _setting(values: dict[str, str], name: str, default: str) -> str:
    return os.environ.get(name, values.get(name, default)).strip()


def _decimal(value: Any, default: str = "0") -> Decimal:
    try:
        return Decimal(str(value if value not in (None, "") else default).replace(",", ""))
    except (InvalidOperation, ValueError):
        return Decimal(default)


def _liquidation_date(value: Any) -> date | None:
    """Parse an operator-scoped US market date (always interpreted in ET)."""
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def us_regular_session_open(reference: datetime | None = None) -> bool:
    """Return whether the US regular equity session is currently open.

    This intentionally models only the regular 09:30--16:00 ET window.  The
    live bridge must never turn a liquidation-only instruction into a
    pre-market or overnight market order.  Exchange holidays are handled by
    the broker (and a rejected order remains auditable), while weekends are
    excluded locally.
    """
    local = (reference or datetime.now(timezone.utc)).astimezone(ET)
    if local.weekday() >= 5:
        return False
    return dt_time(9, 30) <= local.time().replace(tzinfo=None) < dt_time(16, 0)


def liquidation_only_active(
    enabled: bool,
    market_date: date | str | None,
    reference: datetime | None = None,
) -> bool:
    """Scope liquidation-only mode to one US market date.

    A date is compared in America/New_York so one US session can span two
    Korean calendar dates without accidentally re-enabling BUYs at midnight.
    """
    if not enabled:
        return False
    target = _liquidation_date(market_date)
    if target is None:
        return False
    current = (reference or datetime.now(timezone.utc)).astimezone(ET).date()
    return current == target


def normalize_us_order_price(value: Any) -> Decimal:
    """Normalize a US limit price to Kiwoom accepted tick precision."""
    price = _decimal(value)
    if price <= 0:
        return price
    quantum = Decimal("0.01") if price >= Decimal("1") else Decimal("0.0001")
    return price.quantize(quantum, rounding=ROUND_DOWN)


def us_asset_display_totals(
    account: dict[str, Any],
    *,
    krw_per_usd: Decimal | float | int | str,
) -> dict[str, Decimal]:
    """Return explicit USD/KRW display totals without changing broker values.

    ``equity`` and ``orderable_cash`` are USD values from Kiwoom's overseas
    account endpoint, while ``krw_cash`` is the separate KRW-order-service
    balance. The converted KRW amount and combined total are estimates for
    display only; order validation still uses the broker's symbol-specific
    quantity response.
    """
    rate = _decimal(krw_per_usd)
    krw_cash = _decimal(account.get("krw_cash"))
    krw_cash_usd_estimate = (
        (krw_cash / rate).quantize(Decimal("0.01"))
        if krw_cash and rate > 0
        else Decimal("0")
    )
    usd_equity = _decimal(account.get("equity"))
    return {
        "usd_equity": usd_equity,
        "krw_cash": krw_cash,
        "krw_cash_usd_estimate": krw_cash_usd_estimate,
        "total_assets_usd_estimate": usd_equity + krw_cash_usd_estimate,
    }


def _mask_account(value: str) -> str:
    digits = re.sub(r"\D", "", value or "")
    if len(digits) < 4:
        return "미확인"
    return f"****-{digits[-4:]}"


def _database_connection(database_url: str):
    if not database_url:
        raise ValueError("DATABASE_URL is not configured")
    parsed = urlparse(database_url)
    return pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )


@dataclass(frozen=True)
class LiveUSSettings:
    env_file: Path
    max_order_notional: Decimal
    max_daily_buy_notional: Decimal
    max_order_quantity: int
    allow_market_buy: bool
    confirmation: str
    # Live-US caps are configured in KRW by the operator.  The broker order
    # APIs report USD notionals, so a conservative configured conversion rate
    # is used only for the local guardrail; Kiwoom's own cash/orderable checks
    # remain authoritative.
    max_order_notional_krw: Decimal = Decimal("0")
    max_daily_buy_notional_krw: Decimal = Decimal("0")
    krw_per_usd: Decimal = Decimal("2000")
    liquidation_only: bool = False
    liquidation_market_date: date | None = None

    @classmethod
    def from_env(cls, env_file: str | Path = ".env.kiwoom") -> "LiveUSSettings":
        values = _env_values(env_file)
        krw_per_usd = max(
            Decimal("1"),
            _decimal(_setting(values, "KIWOOM_US_LIVE_KRW_PER_USD", "2000")),
        )
        max_order_krw = max(
            Decimal("0"),
            _decimal(_setting(values, "KIWOOM_US_LIVE_MAX_ORDER_NOTIONAL_KRW", "0")),
        )
        max_daily_krw = max(
            Decimal("0"),
            _decimal(_setting(values, "KIWOOM_US_LIVE_MAX_DAILY_BUY_NOTIONAL_KRW", "0")),
        )
        # Keep the legacy USD fields as a compatibility fallback for callers
        # that have not migrated their env file yet. When both currencies are
        # explicitly configured, retain both independent guardrails and apply
        # the tighter one at order time.
        explicit_order_usd = _decimal(
            _setting(values, "KIWOOM_US_LIVE_MAX_ORDER_NOTIONAL", "0")
        )
        legacy_order_usd = max(
            Decimal("1"),
            _decimal(_setting(values, "KIWOOM_US_LIVE_MAX_ORDER_NOTIONAL", "500")),
        )
        legacy_daily_usd = max(
            Decimal("1"),
            _decimal(_setting(values, "KIWOOM_US_LIVE_MAX_DAILY_BUY_NOTIONAL", "1000")),
        )
        max_order_krw = max_order_krw or legacy_order_usd * krw_per_usd
        max_daily_krw = max_daily_krw or legacy_daily_usd * krw_per_usd
        order_usd = (
            max(Decimal("1"), explicit_order_usd)
            if explicit_order_usd > 0
            else max(Decimal("1"), max_order_krw / krw_per_usd)
        )
        return cls(
            env_file=Path(env_file),
            max_order_notional=order_usd,
            max_daily_buy_notional=max(Decimal("1"), max_daily_krw / krw_per_usd),
            # 0 means no local quantity cap.  The broker's symbol/price
            # specific orderable quantity is still required below.
            max_order_quantity=max(0, int(_setting(values, "KIWOOM_US_LIVE_MAX_ORDER_QUANTITY", "5"))),
            allow_market_buy=_setting(
                values, "KIWOOM_US_LIVE_ALLOW_MARKET_BUY", "false"
            ).lower() in {"1", "true", "yes", "on"},
            confirmation=_setting(values, "KIWOOM_US_LIVE_CONFIRMATION", "LIVE") or "LIVE",
            max_order_notional_krw=max_order_krw,
            max_daily_buy_notional_krw=max_daily_krw,
            krw_per_usd=krw_per_usd,
            liquidation_only=_setting(
                values, "KIWOOM_US_LIVE_LIQUIDATION_ONLY", "false"
            ).lower() in {"1", "true", "yes", "on"},
            liquidation_market_date=_liquidation_date(
                _setting(values, "KIWOOM_US_LIVE_LIQUIDATION_DATE", "")
            ),
        )


def ensure_live_us_schema(database_url: str) -> None:
    """Create the live audit ledger during process startup, never in a GET."""
    if not database_url:
        return
    # Unit/test and diagnostic callers sometimes pass a placeholder URL.  Do
    # not turn schema initialization into a connection attempt for a URL that
    # cannot possibly describe a PostgreSQL database; real configured URLs
    # still fail loudly so deployment errors remain visible.
    parsed = urlparse(database_url)
    if not parsed.username or not parsed.hostname or not parsed.path.lstrip("/"):
        return
    conn = _database_connection(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS kiwoom_us_live_order_ledger (
                id BIGSERIAL PRIMARY KEY,
                idempotency_key TEXT NOT NULL UNIQUE,
                username TEXT NOT NULL,
                action TEXT NOT NULL,
                side TEXT NOT NULL DEFAULT '',
                symbol TEXT NOT NULL,
                exchange TEXT NOT NULL,
                quantity BIGINT NOT NULL DEFAULT 0,
                order_type TEXT NOT NULL DEFAULT '',
                limit_price NUMERIC(20,6),
                reference_price NUMERIC(20,6),
                requested_notional NUMERIC(20,6) NOT NULL DEFAULT 0,
                execute_requested BOOLEAN NOT NULL DEFAULT FALSE,
                status TEXT NOT NULL,
                order_no TEXT,
                request JSONB NOT NULL DEFAULT '{}'::jsonb,
                response JSONB NOT NULL DEFAULT '{}'::jsonb,
                error TEXT,
                submitted_at TIMESTAMPTZ,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_kiwoom_us_live_order_day
            ON kiwoom_us_live_order_ledger(created_at, action, side, status)
            """
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


def _json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value


def _order_row(row: Any) -> dict[str, Any]:
    return {
        "id": int(row[0]),
        "idempotency_key": row[1],
        "username": row[2],
        "action": row[3],
        "side": row[4],
        "symbol": row[5],
        "exchange": row[6],
        "quantity": int(row[7] or 0),
        "order_type": row[8],
        "limit_price": row[9],
        "reference_price": row[10],
        "requested_notional": row[11],
        "execute_requested": bool(row[12]),
        "status": row[13],
        "order_no": row[14] or "",
        "request": row[15] if isinstance(row[15], dict) else {},
        "response": row[16] if isinstance(row[16], dict) else {},
        "error": row[17] or "",
        "submitted_at": row[18],
        "created_at": row[19],
        "updated_at": row[20],
    }


LEDGER_SELECT = """
    SELECT id,idempotency_key,username,action,side,symbol,exchange,quantity,
           order_type,limit_price,reference_price,requested_notional,
           execute_requested,status,order_no,request,response,error,
           submitted_at,created_at,updated_at
    FROM kiwoom_us_live_order_ledger
"""


class KiwoomUSLiveGateway:
    def __init__(
        self,
        database_url: str,
        *,
        env_file: str | Path = ".env.kiwoom",
        client: KiwoomClient | None = None,
        settings: LiveUSSettings | None = None,
    ) -> None:
        self.database_url = database_url
        self.settings = settings or LiveUSSettings.from_env(env_file)
        self.config = client.config if client is not None else KiwoomConfig.from_env(env_file)
        self.client = client or KiwoomClient(self.config)

    def _assert_live_account(self) -> dict[str, Any]:
        if self.config.mode != "live":
            raise PermissionError("Kiwoom live page refuses non-live credentials")
        if not self.config.expected_account:
            raise PermissionError("KIWOOM_EXPECTED_ACCOUNT is required for live orders")
        account = verify_expected_account(self.client)
        if not account["matches"]:
            raise PermissionError(
                f"live account mismatch: expected {account['expected_masked']}, "
                f"actual {account['actual_masked']}"
            )
        return account

    def _conn(self):
        return _database_connection(self.database_url)

    def _existing(self, idempotency_key: str) -> dict[str, Any] | None:
        conn = self._conn()
        cur = conn.cursor()
        try:
            cur.execute(LEDGER_SELECT + " WHERE idempotency_key=%s", (idempotency_key,))
            row = cur.fetchone()
            return _order_row(row) if row else None
        finally:
            cur.close()
            conn.close()

    def _insert(
        self,
        *,
        idempotency_key: str,
        username: str,
        action: str,
        side: str,
        symbol: str,
        exchange: str,
        quantity: int,
        order_type: str,
        limit_price: Decimal | None,
        reference_price: Decimal,
        requested_notional: Decimal,
        execute: bool,
        status: str,
        request: dict[str, Any],
        order_no: str = "",
    ) -> dict[str, Any]:
        conn = self._conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO kiwoom_us_live_order_ledger
                    (idempotency_key,username,action,side,symbol,exchange,quantity,
                     order_type,limit_price,reference_price,requested_notional,
                     execute_requested,status,order_no,request)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                RETURNING id
                """,
                (
                    idempotency_key, username, action, side, symbol, exchange, quantity,
                    order_type, limit_price, reference_price, requested_notional,
                    execute, status, order_no or None,
                    json.dumps(_json_safe(request), ensure_ascii=False),
                ),
            )
            conn.commit()
        except Exception:
            conn.rollback()
            existing = self._existing(idempotency_key)
            if existing:
                return existing
            raise
        finally:
            cur.close()
            conn.close()
        return self._existing(idempotency_key) or {}

    def _update(
        self,
        idempotency_key: str,
        status: str,
        *,
        response: dict[str, Any] | None = None,
        error: str = "",
        order_no: str = "",
    ) -> dict[str, Any]:
        conn = self._conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE kiwoom_us_live_order_ledger
                   SET status=%s,response=%s::jsonb,error=%s,order_no=COALESCE(NULLIF(%s,''),order_no),
                       submitted_at=CASE WHEN %s IN ('SUBMITTED','CANCELLED') THEN NOW() ELSE submitted_at END,
                       updated_at=NOW()
                 WHERE idempotency_key=%s
                """,
                (
                    status,
                    json.dumps(_json_safe(response or {}), ensure_ascii=False),
                    error or None,
                    order_no,
                    status,
                    idempotency_key,
                ),
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
            conn.close()
        return self._existing(idempotency_key) or {}

    @staticmethod
    def _validate_key(value: str) -> str:
        key = str(value or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{8,100}", key):
            raise ValueError("idempotency_key must be 8-100 safe characters")
        return key

    def _daily_buy_notional(self) -> Decimal:
        day_start = datetime.now(ET).replace(hour=0, minute=0, second=0, microsecond=0)
        conn = self._conn()
        cur = conn.cursor()
        try:
            placeholders = ",".join(["%s"] * len(ACTIVE_ORDER_STATUSES))
            cur.execute(
                f"""
                SELECT COALESCE(SUM(requested_notional),0)
                  FROM kiwoom_us_live_order_ledger
                 WHERE created_at >= %s AND action='ORDER' AND side='BUY'
                   AND execute_requested=TRUE AND status IN ({placeholders})
                """,
                (day_start.astimezone(timezone.utc), *ACTIVE_ORDER_STATUSES),
            )
            row = cur.fetchone()
            return _decimal(row[0] if row else 0)
        finally:
            cur.close()
            conn.close()

    def recent(self, limit: int = 100) -> list[dict[str, Any]]:
        conn = self._conn()
        cur = conn.cursor()
        try:
            cur.execute(LEDGER_SELECT + " ORDER BY created_at DESC,id DESC LIMIT %s", (max(1, min(limit, 500)),))
            return [_order_row(row) for row in cur.fetchall()]
        finally:
            cur.close()
            conn.close()

    def account_status(self, *, force: bool = False) -> dict[str, Any]:
        cache_key = str(self.settings.env_file.resolve())
        now = time.monotonic()
        with _STATUS_LOCK:
            cached = _STATUS_CACHE.get(cache_key)
            if cached and not force and now - cached[0] < 5:
                return dict(cached[1])
        account_check = self._assert_live_account()
        account = us_account_snapshot(self.client, include_trades=True)
        # Kiwoom reports the USD account and the KRW-order-service balance in
        # separate fields. Keep the broker-confirmed USD equity/orderable
        # values authoritative, and expose a clearly labelled KRW conversion
        # for the dashboard instead of silently folding KRW into P/L or order
        # sizing. The conversion is only an estimate; the broker's symbol
        # specific ust31490 quantity remains the source of truth for orders.
        display_totals = us_asset_display_totals(
            account,
            krw_per_usd=self.settings.krw_per_usd,
        )
        krw_cash = display_totals["krw_cash"]
        krw_cash_usd_estimate = display_totals["krw_cash_usd_estimate"]
        usd_equity = display_totals["usd_equity"]
        total_assets_usd_estimate = display_totals["total_assets_usd_estimate"]
        open_rows = _us_open_orders(self.client)
        open_orders = []
        for row in open_rows:
            quantity = int(_decimal(row.get("ord_qty") or row.get("qty") or 0))
            filled = int(_decimal(row.get("cntr_qty") or row.get("filled_qty") or 0))
            remaining = int(_decimal(row.get("rmnd_qty") or row.get("un_cntr_qty") or max(0, quantity - filled)))
            open_orders.append(
                {
                    "order_no": str(row.get("ord_no") or row.get("order_no") or ""),
                    "symbol": str(row.get("stk_cd") or row.get("symbol") or "").replace("/", "."),
                    "name": str(row.get("stk_nm") or row.get("frgn_stk_nm") or ""),
                    "exchange": normalize_exchange(str(row.get("stex_tp") or row.get("stex_nm") or "")),
                    "side": str(row.get("trde_tp_nm") or row.get("side") or row.get("io_tp_nm") or ""),
                    "quantity": quantity,
                    "filled_quantity": filled,
                    "remaining_quantity": remaining,
                    "price": _decimal(row.get("ord_uv") or row.get("price") or 0),
                    "time": str(row.get("ord_tm") or row.get("time") or ""),
                }
            )
        positions = [_json_safe(row) for row in account.get("positions") or []]
        trades = [_json_safe(row) for row in account.get("trades") or []]
        payload = {
            "connected": True,
            "account_ready": bool(account.get("ready")),
            "account_mismatch": False,
            "broker": "KIWOOM",
            "environment": "live",
            "market": "US",
            "currency": "USD",
            "account": account_check["actual_masked"] or _mask_account(account_check["actual"]),
            "order_locked": not bool(self.config.live_trading_enabled),
            "live_trading_enabled": bool(self.config.live_trading_enabled),
            "limits": {
                "max_order_notional": self.settings.max_order_notional,
                "max_daily_buy_notional": self.settings.max_daily_buy_notional,
                "max_order_quantity": self.settings.max_order_quantity,
                "max_order_notional_krw": self.settings.max_order_notional_krw,
                "max_daily_buy_notional_krw": self.settings.max_daily_buy_notional_krw,
                "krw_per_usd": self.settings.krw_per_usd,
                "daily_buy_notional_used": self._daily_buy_notional(),
                "daily_buy_notional_used_krw": self._daily_buy_notional() * self.settings.krw_per_usd,
                "allow_market_buy": self.settings.allow_market_buy,
            },
            "cash": account.get("cash", Decimal("0")),
            "orderable_cash": account.get("orderable_cash", Decimal("0")),
            "krw_cash": krw_cash,
            "krw_cash_usd_estimate": krw_cash_usd_estimate,
            "total_assets_usd_estimate": total_assets_usd_estimate,
            "equity": usd_equity,
            "starting_equity": account.get("starting_equity", Decimal("0")),
            "position_value": account.get("position_value", Decimal("0")),
            "deposit_balance": account.get("deposit_balance", Decimal("0")),
            "withdrawable_cash": account.get("withdrawable_cash", Decimal("0")),
            "cash_breakdown": {
                "usd_deposit": account.get("deposit_balance", Decimal("0")),
                "usd_orderable": account.get("orderable_cash", Decimal("0")),
                "usd_withdrawable": account.get("withdrawable_cash", Decimal("0")),
                "krw_deposit": krw_cash,
                "krw_per_usd": self.settings.krw_per_usd,
                "krw_deposit_usd_estimate": krw_cash_usd_estimate,
            },
            "unrealized_pnl": account.get("unrealized_pnl", Decimal("0")),
            "realized_pnl": account.get("realized_pnl", Decimal("0")),
            "total_pnl": account.get("total_pnl", Decimal("0")),
            "return_pct": account.get("return_pct", Decimal("0")),
            "positions": positions,
            "open_orders": open_orders,
            "trades": trades,
            "audit": self.recent(100),
            "message": str(account.get("message") or ""),
            "time": datetime.now(timezone.utc).isoformat(),
        }
        payload = _json_safe(payload)
        with _STATUS_LOCK:
            _STATUS_CACHE[cache_key] = (now, payload)
        return dict(payload)

    def submit_order(
        self,
        *,
        idempotency_key: str,
        username: str,
        side: str,
        symbol: str,
        exchange: str,
        quantity: int,
        order_type: str,
        price: Any,
        execute: bool,
        confirmation: str,
        auto_scale: bool = False,
        liquidation: bool = False,
    ) -> dict[str, Any]:
        key = self._validate_key(idempotency_key)
        existing = self._existing(key)
        if existing:
            return {**_json_safe(existing), "duplicate": True}
        account_check = self._assert_live_account()
        normalized_side = str(side or "").strip().upper()
        if normalized_side not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")
        if normalized_side == "BUY" and liquidation_only_active(
            self.settings.liquidation_only,
            self.settings.liquidation_market_date,
        ):
            raise PermissionError(
                "US live account is liquidation-only for the configured market date"
            )
        normalized_symbol = normalize_symbol(symbol)
        normalized_exchange = normalize_exchange(exchange)
        if not normalized_exchange:
            raise ValueError("exchange must be ND, NY, or NA")
        try:
            normalized_quantity = int(quantity)
        except (TypeError, ValueError):
            raise ValueError("quantity must be a positive integer") from None
        if normalized_quantity <= 0 or str(quantity).strip() != str(normalized_quantity):
            raise ValueError("quantity must be a positive integer")
        requested_quantity = normalized_quantity
        if (
            not liquidation
            and not auto_scale
            and self.settings.max_order_quantity > 0
            and normalized_quantity > self.settings.max_order_quantity
        ):
            raise ValueError(f"quantity exceeds live cap ({self.settings.max_order_quantity})")
        normalized_type = str(order_type or "LIMIT").strip().upper()
        if normalized_type not in {"LIMIT", "MARKET"}:
            raise ValueError("order_type must be LIMIT or MARKET")
        if normalized_side == "BUY" and normalized_type == "MARKET" and not self.settings.allow_market_buy:
            raise PermissionError("market BUY is disabled for small live trading")
        limit_price = _decimal(price)
        if normalized_type == "LIMIT" and limit_price <= 0:
            raise ValueError("a positive limit price is required")
        if normalized_type == "LIMIT":
            limit_price = normalize_us_order_price(limit_price)
            if limit_price <= 0:
                raise ValueError("limit price is below Kiwoom tick precision")

        account = us_account_snapshot(self.client, include_trades=False)
        position = next(
            (row for row in account.get("positions") or [] if str(row.get("symbol") or "").upper() == normalized_symbol),
            None,
        )
        reference_price = limit_price
        if normalized_type == "MARKET":
            reference_price = _decimal((position or {}).get("current_price"))
            if reference_price <= 0:
                raise ValueError("market SELL requires a broker position price")

        # Paper strategies size positions for the much larger paper account.
        # The live bridge may therefore receive a valid signal whose quantity
        # is larger than the live account/caps can support.  In bridge mode,
        # reduce it to the largest safe integer quantity; manual live orders
        # keep the original hard-reject behaviour (auto_scale=False).
        if auto_scale and not liquidation:
            quantity_caps: list[int] = []
            if self.settings.max_order_quantity > 0:
                quantity_caps.append(self.settings.max_order_quantity)
            if reference_price > 0:
                if self.settings.max_order_notional > 0:
                    quantity_caps.append(int(self.settings.max_order_notional / reference_price))
                if self.settings.max_order_notional_krw > 0 and self.settings.krw_per_usd > 0:
                    quantity_caps.append(
                        int(
                            self.settings.max_order_notional_krw
                            / (reference_price * self.settings.krw_per_usd)
                        )
                    )
            if quantity_caps:
                normalized_quantity = min(normalized_quantity, *quantity_caps)
            if normalized_quantity <= 0:
                raise ValueError("live caps leave no affordable whole-share quantity")

        requested_notional = reference_price * normalized_quantity
        requested_notional_krw = requested_notional * self.settings.krw_per_usd
        if not liquidation and requested_notional > self.settings.max_order_notional:
            raise ValueError(
                "order notional exceeds live USD cap "
                f"(${self.settings.max_order_notional:,.2f})"
            )
        if not liquidation and requested_notional_krw > self.settings.max_order_notional_krw:
            raise ValueError(
                "order notional exceeds live cap "
                f"(₩{self.settings.max_order_notional_krw:,.0f})"
            )
        if normalized_side == "BUY":
            # A KRW-order service can legitimately report USD orderable cash
            # as zero.  Ask Kiwoom for the symbol/price-specific quantity so
            # the broker, not a local USD-only estimate, remains authoritative.
            try:
                orderable_payload = self.client.us_orderable(
                    normalized_symbol,
                    str(reference_price),
                    normalized_exchange,
                )
            except KiwoomError as exc:
                raise ValueError("Kiwoom 주문가능수량을 조회하지 못해 주문을 차단했습니다") from exc
            orderable_quantity = _us_orderable_quantity(orderable_payload)
            if orderable_quantity <= 0:
                if str(orderable_payload.get("krw_ord_rqst_yn") or "").upper() == "Y":
                    raise ValueError(
                        "Kiwoom reports no KRW-orderable quantity; check the 원화주문 설정금 반영 시점"
                    )
                raise ValueError("Kiwoom 주문가능수량이 0이어서 주문을 차단했습니다")
            if auto_scale:
                normalized_quantity = min(normalized_quantity, int(orderable_quantity))
                if normalized_quantity <= 0:
                    raise ValueError("Kiwoom 주문가능수량이 0이어서 주문을 차단했습니다")
                requested_notional = reference_price * normalized_quantity
                requested_notional_krw = requested_notional * self.settings.krw_per_usd
            elif normalized_quantity > int(orderable_quantity):
                raise ValueError(
                    f"quantity exceeds Kiwoom orderable quantity ({int(orderable_quantity)})"
                )
            daily_used = self._daily_buy_notional()
            daily_used_krw = daily_used * self.settings.krw_per_usd
            if auto_scale and self.settings.max_daily_buy_notional_krw > daily_used_krw:
                remaining_daily_krw = self.settings.max_daily_buy_notional_krw - daily_used_krw
                daily_quantity = int(remaining_daily_krw / (reference_price * self.settings.krw_per_usd))
                normalized_quantity = min(normalized_quantity, daily_quantity)
                if normalized_quantity <= 0:
                    raise ValueError("daily BUY cap leaves no affordable whole-share quantity")
                requested_notional = reference_price * normalized_quantity
                requested_notional_krw = requested_notional * self.settings.krw_per_usd
            if daily_used_krw + requested_notional_krw > self.settings.max_daily_buy_notional_krw:
                raise ValueError(
                    "daily BUY notional cap exceeded "
                    f"(₩{daily_used_krw:,.0f} + ₩{requested_notional_krw:,.0f} "
                    f"> ₩{self.settings.max_daily_buy_notional_krw:,.0f})"
                )
        else:
            held = int(_decimal((position or {}).get("quantity")))
            if auto_scale:
                normalized_quantity = min(normalized_quantity, held)
                if normalized_quantity <= 0:
                    raise ValueError("Kiwoom 보유수량이 0이어서 매도를 차단했습니다")
                requested_notional = reference_price * normalized_quantity
                requested_notional_krw = requested_notional * self.settings.krw_per_usd
            elif normalized_quantity > held:
                raise ValueError(f"SELL quantity exceeds broker holding ({held})")

        request = {
            "account": account_check["actual_masked"],
            "side": normalized_side,
            "symbol": normalized_symbol,
            "exchange": normalized_exchange,
            "quantity": normalized_quantity,
            "requested_quantity": requested_quantity,
            "auto_scaled": bool(auto_scale and normalized_quantity < requested_quantity),
            "order_type": normalized_type,
            "price": str(limit_price) if normalized_type == "LIMIT" else "",
            "execute": bool(execute),
            "liquidation": bool(liquidation),
        }
        status = "PENDING" if execute else "VALIDATED"
        row = self._insert(
            idempotency_key=key,
            username=username,
            action="ORDER",
            side=normalized_side,
            symbol=normalized_symbol,
            exchange=normalized_exchange,
            quantity=normalized_quantity,
            order_type=normalized_type,
            limit_price=limit_price if normalized_type == "LIMIT" else None,
            reference_price=reference_price,
            requested_notional=requested_notional,
            execute=execute,
            status=status,
            request=request,
        )
        if not execute:
            result = _json_safe(row)
            if auto_scale and normalized_quantity < requested_quantity:
                result["scaled_from_quantity"] = requested_quantity
            return result
        if confirmation.strip() != self.settings.confirmation:
            result = _json_safe(self._update(key, "BLOCKED", error="live confirmation mismatch"))
            if auto_scale and normalized_quantity < requested_quantity:
                result["scaled_from_quantity"] = requested_quantity
            return result
        if not self.config.live_trading_enabled:
            result = _json_safe(self._update(key, "BLOCKED", error="live order switch is locked"))
            if auto_scale and normalized_quantity < requested_quantity:
                result["scaled_from_quantity"] = requested_quantity
            return result
        try:
            response = self.client.us_order(
                normalized_side.lower(),
                normalized_symbol,
                normalized_quantity,
                price=str(limit_price) if normalized_type == "LIMIT" else "",
                exchange=normalized_exchange,
                market=normalized_type == "MARKET",
            )
            order_no = extract_order_no(response)
            result = _json_safe(self._update(key, "SUBMITTED", response=response, order_no=order_no))
            if auto_scale and normalized_quantity < requested_quantity:
                result["scaled_from_quantity"] = requested_quantity
            return result
        except Exception as exc:
            # An interrupted HTTP call is intentionally UNKNOWN and is never
            # retried automatically; the broker's open orders must be checked.
            result = _json_safe(self._update(key, "UNKNOWN", error=str(exc)[:500]))
            if auto_scale and normalized_quantity < requested_quantity:
                result["scaled_from_quantity"] = requested_quantity
            return result

    def cancel_order(
        self,
        *,
        idempotency_key: str,
        username: str,
        order_no: str,
        symbol: str,
        exchange: str,
        execute: bool,
        confirmation: str,
    ) -> dict[str, Any]:
        key = self._validate_key(idempotency_key)
        existing = self._existing(key)
        if existing:
            return {**_json_safe(existing), "duplicate": True}
        self._assert_live_account()
        normalized_order_no = str(order_no or "").strip()
        if not normalized_order_no:
            raise ValueError("order_no is required")
        normalized_symbol = normalize_symbol(symbol)
        normalized_exchange = normalize_exchange(exchange)
        if not normalized_exchange:
            raise ValueError("exchange must be ND, NY, or NA")
        open_rows = _us_open_orders(self.client)
        broker_open = next(
            (
                row for row in open_rows
                if str(row.get("ord_no") or row.get("order_no") or "").strip() == normalized_order_no
            ),
            None,
        )
        if broker_open is None:
            raise ValueError("broker open order was not found; cancel was not sent")
        request = {
            "order_no": normalized_order_no,
            "symbol": normalized_symbol,
            "exchange": normalized_exchange,
            "execute": bool(execute),
        }
        row = self._insert(
            idempotency_key=key,
            username=username,
            action="CANCEL",
            side="",
            symbol=normalized_symbol,
            exchange=normalized_exchange,
            quantity=0,
            order_type="CANCEL",
            limit_price=None,
            reference_price=Decimal("0"),
            requested_notional=Decimal("0"),
            execute=execute,
            status="PENDING" if execute else "VALIDATED",
            request=request,
            order_no=normalized_order_no,
        )
        if not execute:
            return _json_safe(row)
        if confirmation.strip() != self.settings.confirmation:
            return _json_safe(self._update(key, "BLOCKED", error="live confirmation mismatch"))
        if not self.config.live_trading_enabled:
            return _json_safe(self._update(key, "BLOCKED", error="live order switch is locked"))
        try:
            response = self.client.us_cancel_order(
                normalized_order_no, normalized_symbol, normalized_exchange
            )
            return _json_safe(
                self._update(key, "CANCELLED", response=response, order_no=normalized_order_no)
            )
        except Exception as exc:
            return _json_safe(self._update(key, "UNKNOWN", error=str(exc)[:500]))
