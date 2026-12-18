from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pg8000.dbapi
import requests

from kis_us_trader.config import load_dotenv
from kis_us_trader.kr_directional import (
    KOREA_DIRECTIONAL_STRATEGY_ACCOUNT_ID,
    korea_directional_symbol_allowed,
)

from .client import KiwoomClient, KiwoomError
from .config import KiwoomConfig


KST = timezone(timedelta(hours=9))
# PARTIAL remains active because the broker may still hold an unfilled
# remainder.  Treating it as terminal allows the paper engine to report a
# fully closed position while Kiwoom still has sellable inventory.
ACTIVE_STATUSES = ("PENDING", "SUBMITTED", "PARTIAL", "UNKNOWN")
DAILY_NOTIONAL_STATUSES = (*ACTIVE_STATUSES, "FILLED")


@dataclass(frozen=True)
class PaperTrade:
    paper_trade_id: int
    account_id: str
    timestamp: datetime
    side: str
    symbol: str
    quantity: Decimal
    reference_price: Decimal
    reason: str
    strategy_snapshot: dict[str, Any]


@dataclass(frozen=True)
class PositionGuard:
    guard_id: int
    symbol: str
    quantity: Decimal
    stop_price: Decimal | None
    underlying_symbol: str
    underlying_stop_price: Decimal | None


@dataclass(frozen=True)
class ExecutorSettings:
    enabled: bool
    start_at: datetime
    start_after_id: int
    account_prefix: str
    interval_seconds: float
    retry_seconds: float
    batch_size: int
    max_order_notional: Decimal
    max_daily_notional: Decimal
    max_orders_per_day: int
    margin_enabled: bool
    credit_enabled: bool
    status_file: Path
    execution_cache_file: Path = Path("logs/kiwoom-domestic-executions.json")

    @classmethod
    def from_env(cls, *, interval_seconds: float | None = None) -> "ExecutorSettings":
        start_raw = os.getenv("KIWOOM_MOCK_START_AT", "").strip()
        if not start_raw:
            raise ValueError("KIWOOM_MOCK_START_AT is required")
        start_at = datetime.fromisoformat(start_raw)
        if start_at.tzinfo is None:
            start_at = start_at.replace(tzinfo=KST)
        prefix = os.getenv("KIWOOM_MOCK_ACCOUNT_PREFIX", "kr-paper-").strip()
        if not prefix:
            raise ValueError("KIWOOM_MOCK_ACCOUNT_PREFIX must not be empty")
        return cls(
            enabled=env_enabled("KIWOOM_MOCK_ORDER_ENABLED"),
            start_at=start_at.astimezone(KST),
            start_after_id=max(0, int(os.getenv("KIWOOM_MOCK_START_AFTER_ID", "0"))),
            account_prefix=prefix,
            interval_seconds=max(
                0.5,
                interval_seconds
                if interval_seconds is not None
                else float(os.getenv("KIWOOM_MOCK_POLL_SECONDS", "2")),
            ),
            retry_seconds=max(10.0, float(os.getenv("KIWOOM_MOCK_RETRY_SECONDS", "60"))),
            batch_size=max(1, min(100, int(os.getenv("KIWOOM_MOCK_BATCH_SIZE", "20")))),
            max_order_notional=Decimal(os.getenv("KIWOOM_MOCK_MAX_ORDER_NOTIONAL", "10000000")),
            max_daily_notional=Decimal(os.getenv("KIWOOM_MOCK_MAX_DAILY_NOTIONAL", "100000000")),
            # 0 disables the mock account's daily count limit.  The separate
            # per-order notional cap remains active unless explicitly changed.
            max_orders_per_day=max(0, int(os.getenv("KIWOOM_MOCK_MAX_ORDERS_PER_DAY", "100"))),
            margin_enabled=env_enabled("KIWOOM_MOCK_MARGIN_ENABLED"),
            credit_enabled=env_enabled("KIWOOM_MOCK_CREDIT_ENABLED"),
            status_file=Path(
                os.getenv("KIWOOM_MOCK_STATUS_FILE", "logs/kiwoom-mock-executor-status.json")
            ).expanduser(),
            execution_cache_file=Path(
                os.getenv(
                    "KIWOOM_MOCK_EXECUTION_CACHE_FILE",
                    "logs/kiwoom-domestic-executions.json",
                )
            ).expanduser(),
        )


def env_enabled(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def domestic_code(symbol: str) -> str:
    normalized = symbol.strip().upper()
    if normalized.endswith((".KS", ".KQ")):
        normalized = normalized[:-3]
    if len(normalized) != 6 or not normalized.isalnum():
        raise ValueError(f"unsupported Korean stock symbol: {symbol}")
    return normalized


def integer_quantity(quantity: Decimal) -> int:
    integral = quantity.to_integral_value()
    if quantity <= 0 or quantity != integral:
        raise ValueError(f"Korean stock quantity must be a positive integer: {quantity}")
    return int(integral)


def normalize_account_number(value: Any) -> str:
    return "".join(character for character in str(value or "") if character.isdigit())


def account_numbers_match(expected: Any, actual: Any) -> bool:
    expected_number = normalize_account_number(expected)
    actual_number = normalize_account_number(actual)
    if not actual_number:
        return False
    if not expected_number:
        return True
    if actual_number == expected_number:
        return True
    # HTS shows the eight-digit base account while ka00001 appends a
    # two-digit product code to that same account number.
    if len(expected_number) == 8 and len(actual_number) == 10:
        return actual_number.startswith(expected_number)
    if len(expected_number) == 10 and len(actual_number) == 8:
        return expected_number.startswith(actual_number)
    return False


def masked_account_number(value: Any) -> str:
    normalized = normalize_account_number(value)
    if not normalized:
        return "미확인"
    base_account = normalized[:8] if len(normalized) == 10 else normalized
    return f"****-{base_account[-4:]}"


def linked_account_number(payload: dict[str, Any]) -> str:
    direct = normalize_account_number(payload.get("acctNo") or payload.get("acnt_no"))
    if direct:
        return direct
    for key in ("accounts", "account_list", "acnt_list"):
        rows = payload.get(key) or []
        if isinstance(rows, dict):
            rows = [rows]
        for row in rows:
            if not isinstance(row, dict):
                continue
            found = normalize_account_number(row.get("acctNo") or row.get("acnt_no"))
            if found:
                return found
    return ""


def verify_expected_account(client: KiwoomClient) -> dict[str, Any]:
    expected = normalize_account_number(client.config.expected_account)
    actual = linked_account_number(client.domestic_accounts())
    matches = account_numbers_match(expected, actual)
    return {
        "matches": matches,
        "expected": expected,
        "actual": actual,
        "expected_masked": masked_account_number(expected),
        "actual_masked": masked_account_number(actual),
    }


def broker_amount(value: Any) -> Decimal:
    raw = str(value or "").strip().replace(",", "")
    if not raw:
        return Decimal("0")
    try:
        return max(Decimal("0"), Decimal(raw))
    except ArithmeticError:
        return Decimal("0")


def position_guard_trigger_reason(
    *,
    price: Decimal | None,
    stop_price: Decimal | None,
    underlying_price: Decimal | None,
    underlying_stop_price: Decimal | None,
) -> str:
    if price is not None and stop_price is not None and price <= stop_price:
        return f"manual residual stop: {price} <= {stop_price}"
    if (
        underlying_price is not None
        and underlying_stop_price is not None
        and underlying_price <= underlying_stop_price
    ):
        return f"manual underlying stop: {underlying_price} <= {underlying_stop_price}"
    return ""


def margin_limits(response: dict[str, Any]) -> tuple[Decimal, Decimal, str]:
    """Return (no-margin amount, applied-margin amount, applied rate)."""
    cash_amount = broker_amount(response.get("min_ord_alow_amt") or response.get("ord_alowa"))
    rate = str(response.get("aplc_rt") or "").strip().rstrip("%")
    margin_amount = broker_amount(response.get(f"profa_{rate}ord_alow_amt")) if rate.isdigit() else Decimal("0")
    if margin_amount <= 0:
        candidates = [
            broker_amount(value)
            for key, value in response.items()
            if key.startswith("profa_") and key.endswith("ord_alow_amt")
        ]
        margin_amount = max(candidates, default=cash_amount)
    return cash_amount, max(cash_amount, margin_amount), rate


def is_transient_preflight_error(exc: BaseException) -> bool:
    """Return whether a broker preflight request is safe to retry later."""
    message = str(exc)
    return (
        "허용된 요청 개수를 초과" in message
        or "[1700:" in message
        or "rate limit" in message.lower()
    )


def extract_order_no(response: dict[str, Any]) -> str:
    output = response.get("output") if isinstance(response.get("output"), dict) else {}
    for value in (
        response.get("ord_no"),
        response.get("order_no"),
        output.get("ord_no"),
        output.get("ODNO"),
    ):
        if value not in (None, ""):
            return str(value)
    return ""


def safe_error(exc: BaseException, config: KiwoomConfig | None = None) -> str:
    message = str(exc)
    if config is not None:
        for secret in (config.app_key, config.secret_key):
            if secret:
                message = message.replace(secret, "<redacted>")
    return message[:500]


def write_status(path: Path, state: str, detail: str, **extra: Any) -> None:
    payload = {
        "updated_at": datetime.now(KST).isoformat(),
        "state": state,
        "detail": detail,
        **extra,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")
    temporary.replace(path)


def write_execution_cache(path: Path, response: dict[str, Any]) -> None:
    rows = response.get("cntr") or response.get("output") or []
    if isinstance(rows, dict):
        rows = [rows]
    if not isinstance(rows, list):
        rows = []
    session_date = datetime.now(KST).date().isoformat()
    if not rows and path.is_file():
        try:
            previous = json.loads(path.read_text(encoding="utf-8"))
            if (
                str(previous.get("session_date") or "") == session_date
                and previous.get("cntr")
            ):
                # A transient empty response must not erase known fills from
                # the same trading day. The date boundary still clears them.
                return
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            pass
    payload = {
        "updated_at": datetime.now(KST).isoformat(),
        "session_date": session_date,
        "cntr": rows,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")
    temporary.replace(path)


class KiwoomMockExecutor:
    """Mirror new Korean paper fills to the Kiwoom mock-investment account.

    The paper trade id is the idempotency key. A row is persisted before the
    network call; UNKNOWN orders are never retried automatically because the
    broker may have accepted a request whose response was lost.
    """

    def __init__(
        self,
        database_url: str,
        client: KiwoomClient,
        settings: ExecutorSettings,
    ) -> None:
        if client.config.mode != "mock":
            raise PermissionError("Kiwoom mock executor refuses non-mock credentials")
        if not client.config.live_trading_enabled:
            raise PermissionError("KIWOOM_LIVE_TRADING_ENABLED must be true in the mock-only env file")
        parsed = urlparse(database_url)
        self.conn = pg8000.dbapi.connect(
            user=parsed.username,
            password=parsed.password,
            host=parsed.hostname,
            port=parsed.port or 5432,
            database=parsed.path.lstrip("/"),
        )
        self.conn.autocommit = False
        self.client = client
        self.settings = settings
        self._credit_capability_supported: bool | None = None
        self.ensure_schema()

    def close(self) -> None:
        self.conn.close()

    def ensure_schema(self) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS kiwoom_mock_order_ledger (
                    id BIGSERIAL PRIMARY KEY,
                    paper_trade_id BIGINT NOT NULL UNIQUE,
                    account_id TEXT NOT NULL,
                    environment TEXT NOT NULL DEFAULT 'mock',
                    side TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    quantity NUMERIC(20,8) NOT NULL,
                    reference_price NUMERIC(18,6) NOT NULL,
                    requested_notional NUMERIC(20,6) NOT NULL,
                    status TEXT NOT NULL,
                    order_no TEXT,
                    reason TEXT NOT NULL DEFAULT '',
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
                CREATE INDEX IF NOT EXISTS idx_kiwoom_mock_order_strategy_symbol
                ON kiwoom_mock_order_ledger(account_id, symbol, status, paper_trade_id)
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS kiwoom_mock_position_guards (
                    id BIGSERIAL PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    quantity NUMERIC(20,8) NOT NULL,
                    stop_price NUMERIC(18,6),
                    underlying_symbol TEXT NOT NULL DEFAULT '',
                    underlying_stop_price NUMERIC(18,6),
                    status TEXT NOT NULL DEFAULT 'ACTIVE',
                    trigger_reason TEXT NOT NULL DEFAULT '',
                    order_no TEXT,
                    response JSONB NOT NULL DEFAULT '{}'::jsonb,
                    error TEXT,
                    triggered_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
            cur.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_kiwoom_mock_position_guard_active
                ON kiwoom_mock_position_guards(symbol)
                WHERE status='ACTIVE'
                """
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def pending_trades(self) -> list[PaperTrade]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT t.id, t.account_id, t.ts, t.side, t.symbol, t.qty, t.price, t.reason,
                       t.strategy_snapshot
                FROM paper_trades t
                JOIN paper_accounts a ON a.account_id=t.account_id
                LEFT JOIN kiwoom_mock_order_ledger k ON k.paper_trade_id=t.id
                WHERE a.market='KR'
                  AND (LOWER(t.side)='sell' OR a.trading_enabled=true)
                  AND t.account_id LIKE %s
                  AND t.id > %s
                  AND t.ts >= %s
                  AND k.paper_trade_id IS NULL
                ORDER BY t.id
                LIMIT %s
                """,
                (
                    self.settings.account_prefix + "%",
                    self.settings.start_after_id,
                    self.settings.start_at,
                    self.settings.batch_size,
                ),
            )
            return [
                PaperTrade(
                    paper_trade_id=int(row[0]),
                    account_id=str(row[1]),
                    timestamp=row[2],
                    side=str(row[3]).upper(),
                    symbol=str(row[4]).upper(),
                    quantity=Decimal(str(row[5])),
                    reference_price=Decimal(str(row[6])),
                    reason=str(row[7] or ""),
                    strategy_snapshot=row[8] if isinstance(row[8], dict) else {},
                )
                for row in cur.fetchall()
            ]
        finally:
            cur.close()
            # Release the read transaction before the next polling cycle so
            # it cannot hold relation locks behind a schema operation.
            self.conn.commit()

    def process_once(self) -> dict[str, int]:
        counts = {
            "submitted": 0,
            "rejected": 0,
            "blocked": 0,
            "unknown": 0,
            "deferred": 0,
            "guard_submitted": 0,
            "guard_rejected": 0,
        }
        guard_status = self.process_position_guards()
        if guard_status in counts:
            counts[guard_status] += 1
        for trade in self.pending_trades():
            status = self.submit(trade).lower()
            if status in counts:
                counts[status] += 1
        # Kiwoom accepts a market order before the entire quantity is
        # necessarily filled.  Reconcile the broker's cumulative fill report
        # after submission so a partial exit is visible instead of remaining
        # falsely marked SUBMITTED forever.  This is read-only and never
        # creates a follow-up order.
        self.reconcile_executions()
        return counts

    def process_position_guards(self) -> str:
        """Submit a broker-only residual exit once its protection level breaks.

        A broker position can survive after its original paper strategy row was
        already consumed by a partial liquidation. Such inventory is invisible
        to the strategy stop loop, so an explicit guard owns only that residual
        quantity. The guard is claimed in PostgreSQL before the network call;
        a lost response therefore cannot create duplicate sell orders.
        """
        guard = self._active_position_guard()
        if guard is None:
            return ""
        price, price_time = self._latest_guard_price(guard.symbol)
        underlying_price, underlying_time = self._latest_guard_price(guard.underlying_symbol)
        reason = position_guard_trigger_reason(
            price=price,
            stop_price=guard.stop_price,
            underlying_price=underlying_price,
            underlying_stop_price=guard.underlying_stop_price,
        )
        if not reason:
            return ""
        now_kst = datetime.now(KST)
        trigger_time = price_time if reason.startswith("manual residual stop") else underlying_time
        if trigger_time is None or now_kst - trigger_time.astimezone(KST) > timedelta(minutes=3):
            return ""
        cur = self.conn.cursor()
        try:
            cur.execute(
                """UPDATE kiwoom_mock_position_guards
                   SET status='TRIGGERING',trigger_reason=%s,triggered_at=NOW(),updated_at=NOW()
                   WHERE id=%s AND status='ACTIVE'
                   RETURNING id""",
                (reason, guard.guard_id),
            )
            claimed = cur.fetchone()
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()
        if not claimed:
            return ""

        order_attempted = False
        try:
            available = self._broker_available_quantity(guard.symbol)
            quantity = min(integer_quantity(guard.quantity), available)
            if quantity <= 0:
                self._update_position_guard(
                    guard.guard_id,
                    status="CLOSED",
                    reason=reason,
                    error="no broker inventory available",
                )
                return ""
            order_attempted = True
            response = self.client.domestic_order(
                "sell",
                domestic_code(guard.symbol),
                quantity,
                exchange="KRX",
                market=True,
            )
            self._update_position_guard(
                guard.guard_id,
                status="SUBMITTED",
                reason=reason,
                order_no=extract_order_no(response),
                response=response,
            )
            return "guard_submitted"
        except Exception as exc:
            retryable_preflight = (not order_attempted) or is_transient_preflight_error(exc)
            # A query failure or an explicit broker rate-limit response occurs
            # before order acceptance and is safe to retry. Once a network
            # order call has an ambiguous response, never re-arm automatically.
            self._update_position_guard(
                guard.guard_id,
                status=(
                    "ACTIVE"
                    if retryable_preflight
                    else "UNKNOWN"
                    if isinstance(exc, requests.RequestException)
                    else "REJECTED"
                ),
                reason=reason,
                error=safe_error(exc, self.client.config),
            )
            return "deferred" if retryable_preflight else "guard_rejected"

    def _active_position_guard(self) -> PositionGuard | None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT id,symbol,quantity,stop_price,underlying_symbol,underlying_stop_price
                   FROM kiwoom_mock_position_guards
                   WHERE status='ACTIVE'
                     AND updated_at <= NOW() - INTERVAL '5 seconds'
                   ORDER BY id
                   LIMIT 1"""
            )
            row = cur.fetchone()
            self.conn.commit()
        finally:
            cur.close()
        if not row:
            return None
        return PositionGuard(
            guard_id=int(row[0]),
            symbol=str(row[1]),
            quantity=Decimal(str(row[2])),
            stop_price=Decimal(str(row[3])) if row[3] is not None else None,
            underlying_symbol=str(row[4] or ""),
            underlying_stop_price=Decimal(str(row[5])) if row[5] is not None else None,
        )

    def _latest_guard_price(self, symbol: str) -> tuple[Decimal | None, datetime | None]:
        normalized = str(symbol or "").strip().upper()
        if not normalized:
            return None, None
        code = domestic_code(normalized)
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT close,bucket
                   FROM bars_1m
                   WHERE symbol IN (%s,%s,%s)
                   ORDER BY bucket DESC
                   LIMIT 1""",
                (code, f"{code}.KS", f"{code}.KQ"),
            )
            row = cur.fetchone()
            self.conn.commit()
        finally:
            cur.close()
        if not row:
            return None, None
        return Decimal(str(row[0])), row[1]

    def _broker_available_quantity(self, symbol: str) -> int:
        code = domestic_code(symbol)
        balance = self.client.domestic_balance()
        for row in balance.get("acnt_evlt_remn_indv_tot") or []:
            row_code = str(row.get("stk_cd") or "").strip().upper().lstrip("A")
            if row_code != code:
                continue
            return max(0, int(broker_amount(row.get("trde_able_qty") or row.get("rmnd_qty"))))
        return 0

    def _update_position_guard(
        self,
        guard_id: int,
        *,
        status: str,
        reason: str,
        order_no: str = "",
        response: dict[str, Any] | None = None,
        error: str = "",
    ) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """UPDATE kiwoom_mock_position_guards
                   SET status=%s,trigger_reason=%s,order_no=NULLIF(%s,''),
                       response=%s::jsonb,error=NULLIF(%s,''),updated_at=NOW()
                   WHERE id=%s""",
                (
                    status,
                    reason,
                    order_no,
                    json.dumps(response or {}, ensure_ascii=False, default=str),
                    error,
                    guard_id,
                ),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def reconcile_executions(self) -> None:
        """Update domestic order status from Kiwoom's cumulative fills.

        ``ka10076`` reports ``cntr_qty`` and ``oso_qty`` per order.  The
        mock executor previously recorded only the initial order-accepted
        response, which hid partial fills such as a 170/1,627 share exit.
        """
        try:
            response = self.client.domestic_executions()
        except Exception:
            # Reconciliation is best effort; an API rate-limit or closed
            # session must not interrupt order delivery on the next cycle.
            return
        rows = response.get("cntr") or response.get("output") or []
        if isinstance(rows, dict):
            rows = [rows]
        execution_cache_file = getattr(getattr(self, "settings", None), "execution_cache_file", None)
        if execution_cache_file is not None:
            write_execution_cache(execution_cache_file, response)
        if not isinstance(rows, list) or not rows:
            return
        cur = self.conn.cursor()
        try:
            for row in rows:
                if not isinstance(row, dict):
                    continue
                order_no = str(row.get("ord_no") or row.get("odno") or "").strip()
                if not order_no:
                    continue
                try:
                    filled = broker_amount(
                        row.get("cntr_qty")
                        or row.get("tot_cntr_qty")
                        or row.get("ccld_qty")
                        or row.get("filled_qty")
                    )
                except Exception:
                    filled = Decimal("0")
                if filled <= 0:
                    continue
                # Kiwoom can reuse a domestic order number on a later
                # trading day. Resolve the newest matching ledger row once
                # and update it by primary key so a current fill cannot
                # overwrite historical executions and P/L attribution.
                cur.execute(
                    "SELECT id,quantity FROM kiwoom_mock_order_ledger WHERE order_no=%s ORDER BY id DESC LIMIT 1",
                    (order_no,),
                )
                found = cur.fetchone()
                if not found:
                    continue
                ledger_id, requested_quantity = found
                requested = Decimal(str(requested_quantity or 0))
                status = "FILLED" if filled >= requested else "PARTIAL"
                execution_json = json.dumps(row, ensure_ascii=False, default=str)
                cur.execute(
                    """UPDATE kiwoom_mock_order_ledger
                       SET status=%s,
                           response=response || %s::jsonb,
                           updated_at=NOW()
                       WHERE id=%s
                         AND (
                             status IS DISTINCT FROM %s
                             OR response->'execution' IS DISTINCT FROM %s::jsonb
                         )""",
                    (
                        status,
                        json.dumps({"execution": row}, ensure_ascii=False, default=str),
                        ledger_id,
                        status,
                        execution_json,
                    ),
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
        finally:
            cur.close()

    def submit(self, trade: PaperTrade) -> str:
        code = domestic_code(trade.symbol)
        quantity = integer_quantity(trade.quantity)
        side = trade.side.lower()
        if side not in {"buy", "sell"}:
            raise ValueError(f"unsupported side: {trade.side}")
        if trade.reference_price <= 0:
            raise ValueError(f"invalid reference price: {trade.reference_price}")
        notional = trade.reference_price * quantity
        request = {
            "paper_trade_id": trade.paper_trade_id,
            "account_id": trade.account_id,
            "side": side,
            "symbol": code,
            "quantity": quantity,
            "order_type": "market",
            "exchange": "KRX",
        }
        financing, financing_detail, financing_block = self._financing_plan(trade, code, notional)
        request["financing"] = financing
        request["financing_detail"] = financing_detail
        # Kiwoom temporarily rejects excess TR requests. Since no order request
        # has been sent yet, leave the trade unreserved and retry on the next poll.
        if financing_detail.get("retryable"):
            return "DEFERRED"
        if not self._reserve(trade, code, quantity, notional, request):
            return "DUPLICATE"

        blocked_reason = financing_block or self._blocked_reason(trade, code, quantity, notional)
        if blocked_reason:
            self._update(trade.paper_trade_id, "BLOCKED", error=blocked_reason)
            self._rollback_unfilled_paper_trade(trade.paper_trade_id)
            return "BLOCKED"

        try:
            if financing == "credit":
                response = self.client.domestic_credit_order(
                    side,
                    code,
                    quantity,
                    exchange="KRX",
                    market=True,
                    credit_deal_type="99",
                )
            else:
                # A normal cash order above min_ord_alow_amt uses the broker's
                # intraday margin facility; it is deliberately recorded as
                # ``margin`` in the ledger even though the order TR is kt10000.
                response = self.client.domestic_order(
                    side,
                    code,
                    quantity,
                    exchange="KRX",
                    market=True,
                )
            self._update(
                trade.paper_trade_id,
                "SUBMITTED",
                response=response,
                order_no=extract_order_no(response),
                submitted=True,
            )
            return "SUBMITTED"
        except requests.RequestException as exc:
            self._update(trade.paper_trade_id, "UNKNOWN", error=safe_error(exc, self.client.config))
            return "UNKNOWN"
        except Exception as exc:
            if is_transient_preflight_error(exc):
                # A broker rate-limit response explicitly means the order was
                # not accepted. Release only our PENDING reservation so the
                # same paper trade can be retried without duplicate risk.
                self._release_pending(trade.paper_trade_id)
                return "DEFERRED"
            self._update(trade.paper_trade_id, "REJECTED", error=safe_error(exc, self.client.config))
            self._rollback_unfilled_paper_trade(trade.paper_trade_id)
            return "REJECTED"

    def _financing_plan(
        self,
        trade: PaperTrade,
        code: str,
        notional: Decimal,
    ) -> tuple[str, dict[str, Any], str]:
        if trade.side.lower() == "sell":
            financing = self._open_financing(trade.account_id, code)
            return financing, {"source": "open-buy-ledger"}, ""

        preference = str(trade.strategy_snapshot.get("financing_preference") or "cash").lower()
        if preference not in {"margin", "credit", "credit-or-margin"}:
            return "cash", {"source": "strategy"}, ""

        price = str(trade.reference_price.quantize(Decimal("1")))
        try:
            capacity = self.client.domestic_margin_capacity(code, price)
            cash_amount, margin_amount, applied_rate = margin_limits(capacity)
        except Exception as exc:
            error = safe_error(exc, self.client.config)
            retryable = is_transient_preflight_error(exc)
            detail = {
                "source": "kt00011",
                "retryable": retryable,
                "error": error,
            }
            if retryable:
                return "cash", detail, ""
            return "cash", detail, f"margin capacity unavailable: {error}"

        detail = {
            "source": "kt00011",
            "applied_margin_rate": applied_rate,
            "no_margin_amount": str(cash_amount),
            "margin_amount": str(margin_amount),
        }
        if notional <= cash_amount:
            return "cash", detail, ""

        credit_allowed = False
        if self.settings.credit_enabled and self._credit_capability_supported is not False:
            try:
                response = self.client.domestic_credit_available(code)
                credit_allowed = "가능" in str(response.get("crd_alow_yn") or "")
                self._credit_capability_supported = True
            except KiwoomError as exc:
                if "모의투자에서는 해당업무가 제공되지 않습니다" in str(exc):
                    self._credit_capability_supported = False
                    detail["credit_unavailable"] = "mock-server-unsupported"
                else:
                    detail["credit_error"] = safe_error(exc, self.client.config)
        if credit_allowed:
            return "credit", detail, ""
        if self.settings.margin_enabled and notional <= margin_amount:
            return "margin", detail, ""
        if not self.settings.margin_enabled:
            return "cash", detail, "intraday margin is disabled"
        return "margin", detail, f"order notional exceeds broker margin capacity {margin_amount}"

    def _open_financing(self, account_id: str, code: str) -> str:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT COALESCE(request->>'financing','cash')
                FROM kiwoom_mock_order_ledger
                WHERE account_id=%s AND symbol=%s AND side='buy' AND status='SUBMITTED'
                  AND created_at >= %s
                ORDER BY paper_trade_id DESC
                LIMIT 1
                """,
                (
                    account_id,
                    code,
                    datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0),
                ),
            )
            row = cur.fetchone()
            return str(row[0]) if row and str(row[0]) in {"cash", "margin", "credit"} else "cash"
        finally:
            cur.close()

    def _reserve(
        self,
        trade: PaperTrade,
        code: str,
        quantity: int,
        notional: Decimal,
        request: dict[str, Any],
    ) -> bool:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO kiwoom_mock_order_ledger
                    (paper_trade_id,account_id,side,symbol,quantity,reference_price,
                     requested_notional,status,reason,request)
                VALUES (%s,%s,%s,%s,%s,%s,%s,'PENDING',%s,%s::jsonb)
                ON CONFLICT(paper_trade_id) DO NOTHING
                """,
                (
                    trade.paper_trade_id,
                    trade.account_id,
                    trade.side.lower(),
                    code,
                    quantity,
                    trade.reference_price,
                    notional,
                    trade.reason,
                    json.dumps(request, ensure_ascii=False),
                ),
            )
            inserted = cur.rowcount == 1
            self.conn.commit()
            return inserted
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def _blocked_reason(
        self,
        trade: PaperTrade,
        code: str,
        quantity: int,
        notional: Decimal,
    ) -> str:
        # Risk limits constrain new exposure, never the closing of an existing
        # broker-backed position. Blocking an exit because its market value rose
        # above the entry cap would leave the account unintentionally exposed.
        if trade.side.lower() == "sell":
            cur = self.conn.cursor()
            try:
                session_start = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
                cur.execute(
                    """
                    SELECT COALESCE(SUM(
                        CASE
                            WHEN side='buy' AND status='FILLED' THEN quantity
                            WHEN side='sell' AND status='FILLED' THEN -quantity
                            WHEN side='sell' AND status IN ('SUBMITTED','PARTIAL')
                                 AND created_at >= %s THEN -quantity
                            ELSE 0
                        END
                    ),0)
                    FROM kiwoom_mock_order_ledger
                    WHERE account_id=%s AND symbol=%s
                      AND paper_trade_id <> %s
                    """,
                    (session_start, trade.account_id, code, trade.paper_trade_id),
                )
                available = Decimal(str(cur.fetchone()[0] or 0))
                if Decimal(quantity) > available:
                    return f"strategy mock inventory shortage: requested {quantity}, available {available}"
                return ""
            finally:
                cur.close()

        if (
            trade.account_id == KOREA_DIRECTIONAL_STRATEGY_ACCOUNT_ID
            and not korea_directional_symbol_allowed(code)
        ):
            return "directional strategy permits only Korean leverage/inverse instruments"

        if self.settings.max_order_notional > 0 and notional > self.settings.max_order_notional:
            return f"order notional exceeds {self.settings.max_order_notional}"
        manual_request = trade.reason.startswith("manual-") or bool(trade.strategy_snapshot.get("manual"))
        if manual_request:
            return ""
        cur = self.conn.cursor()
        try:
            start = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
            cur.execute(
                """
                SELECT COUNT(*), COALESCE(SUM(requested_notional),0)
                FROM kiwoom_mock_order_ledger l
                LEFT JOIN paper_trades t ON t.id=l.paper_trade_id
                WHERE l.created_at >= %s AND LOWER(l.side)='buy' AND l.status = ANY(%s)
                  AND l.paper_trade_id <> %s
                  AND COALESCE(t.restriction_exempt,false)=false
                  AND COALESCE(t.reason,'') NOT LIKE 'manual-%%'
                """,
                (start, list(DAILY_NOTIONAL_STATUSES), trade.paper_trade_id),
            )
            count, total = cur.fetchone()
            if self.settings.max_orders_per_day > 0 and int(count) >= self.settings.max_orders_per_day:
                return "daily order count limit reached"
            if self.settings.max_daily_notional > 0 and Decimal(str(total or 0)) + notional > self.settings.max_daily_notional:
                return "daily order notional limit reached"
            return ""
        finally:
            cur.close()

    def _update(
        self,
        paper_trade_id: int,
        status: str,
        *,
        response: dict[str, Any] | None = None,
        order_no: str = "",
        error: str | None = None,
        submitted: bool = False,
    ) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                UPDATE kiwoom_mock_order_ledger
                SET status=%s, response=%s::jsonb, order_no=%s, error=%s,
                    submitted_at=CASE WHEN %s THEN NOW() ELSE submitted_at END,
                    updated_at=NOW()
                WHERE paper_trade_id=%s
                """,
                (
                    status,
                    json.dumps(response or {}, ensure_ascii=False, default=str),
                    order_no or None,
                    error,
                    submitted,
                    paper_trade_id,
                ),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def _release_pending(self, paper_trade_id: int) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                DELETE FROM kiwoom_mock_order_ledger
                WHERE paper_trade_id=%s AND status='PENDING' AND order_no IS NULL
                """,
                (paper_trade_id,),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def _rollback_unfilled_paper_trade(self, paper_trade_id: int) -> None:
        """Undo a paper fill after Kiwoom proves that no broker order exists.

        Rejected and locally blocked orders are intents, not executions.  They
        remain in the Kiwoom order ledger for diagnostics but must not affect
        strategy cash, positions, P/L, or the user-facing trade history.
        """
        cur = self.conn.cursor()
        try:
            cur.execute("BEGIN")
            cur.execute(
                """
                SELECT account_id,side,symbol,exchange,qty,price,notional,
                       COALESCE(realized_pnl,0),strategy_snapshot,ts
                FROM paper_trades
                WHERE id=%s
                FOR UPDATE
                """,
                (paper_trade_id,),
            )
            row = cur.fetchone()
            if row is None:
                cur.execute("COMMIT")
                return
            account_id = str(row[0])
            side = str(row[1]).upper()
            symbol = str(row[2])
            exchange = str(row[3])
            quantity = Decimal(str(row[4]))
            price = Decimal(str(row[5]))
            notional = Decimal(str(row[6]))
            realized_pnl = Decimal(str(row[7] or 0))
            snapshot = row[8] if isinstance(row[8], dict) else {}
            timestamp = row[9]
            commission = Decimal(str(snapshot.get("commission") or 0))
            transaction_tax = Decimal(str(snapshot.get("transaction_tax") or 0))

            cur.execute(
                """
                SELECT qty,avg_entry,highest_price,opened_at,strategy_snapshot
                FROM paper_positions
                WHERE account_id=%s AND symbol=%s
                FOR UPDATE
                """,
                (account_id, symbol),
            )
            position = cur.fetchone()

            if side == "BUY":
                total_cost = notional + commission
                if position is not None:
                    held_qty = Decimal(str(position[0]))
                    remaining_qty = max(Decimal("0"), held_qty - quantity)
                    if remaining_qty <= Decimal("0.00000001"):
                        cur.execute(
                            "DELETE FROM paper_positions WHERE account_id=%s AND symbol=%s",
                            (account_id, symbol),
                        )
                    else:
                        held_cost = Decimal(str(position[1])) * held_qty
                        remaining_cost = max(Decimal("0"), held_cost - total_cost)
                        cur.execute(
                            """
                            UPDATE paper_positions
                            SET qty=%s,avg_entry=%s,updated_at=NOW()
                            WHERE account_id=%s AND symbol=%s
                            """,
                            (remaining_qty, remaining_cost / remaining_qty, account_id, symbol),
                        )
                cur.execute(
                    "UPDATE paper_accounts SET cash=cash+%s,updated_at=NOW() WHERE account_id=%s",
                    (total_cost, account_id),
                )
            elif side == "SELL":
                net_proceeds = Decimal(
                    str(snapshot.get("net_proceeds") or (notional - commission - transaction_tax))
                )
                entry_price = Decimal(str(snapshot.get("entry_price") or price))
                if position is None:
                    cur.execute(
                        """
                        INSERT INTO paper_positions
                            (account_id,symbol,exchange,qty,avg_entry,highest_price,
                             opened_at,updated_at,strategy_snapshot)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,NOW(),%s::jsonb)
                        """,
                        (
                            account_id,
                            symbol,
                            exchange,
                            quantity,
                            entry_price,
                            max(entry_price, price),
                            timestamp,
                            json.dumps(snapshot, ensure_ascii=False, default=str),
                        ),
                    )
                else:
                    held_qty = Decimal(str(position[0]))
                    restored_qty = held_qty + quantity
                    restored_cost = Decimal(str(position[1])) * held_qty + entry_price * quantity
                    cur.execute(
                        """
                        UPDATE paper_positions
                        SET qty=%s,avg_entry=%s,highest_price=GREATEST(highest_price,%s),
                            updated_at=NOW()
                        WHERE account_id=%s AND symbol=%s
                        """,
                        (restored_qty, restored_cost / restored_qty, price, account_id, symbol),
                    )
                cur.execute(
                    """
                    UPDATE paper_accounts
                    SET cash=cash-%s,realized_pnl=realized_pnl-%s,updated_at=NOW()
                    WHERE account_id=%s
                    """,
                    (net_proceeds, realized_pnl, account_id),
                )
            cur.execute("DELETE FROM paper_trades WHERE id=%s", (paper_trade_id,))
            cur.execute("COMMIT")
        except Exception:
            try:
                cur.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            cur.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Mirror Korean strategy fills to Kiwoom mock investment")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--kiwoom-env-file", default=".env.kiwoom.mock")
    parser.add_argument("--interval", type=float)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)

    load_dotenv(args.env_file)
    load_dotenv(args.kiwoom_env_file)
    try:
        settings = ExecutorSettings.from_env(interval_seconds=args.interval)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        print("error: DATABASE_URL is required", file=sys.stderr)
        return 2

    running = True

    def stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    last_log = ""
    account_validated = False

    def report(state: str, detail: str, **extra: Any) -> None:
        nonlocal last_log
        extra.setdefault("start_at", settings.start_at.isoformat())
        extra.setdefault("start_after_id", settings.start_after_id)
        write_status(settings.status_file, state, detail, **extra)
        message = f"kiwoom mock executor state={state} detail={detail}"
        if message != last_log:
            print(message, flush=True)
            last_log = message

    while running:
        executor: KiwoomMockExecutor | None = None
        config: KiwoomConfig | None = None
        try:
            if not settings.enabled:
                report("disabled", "KIWOOM_MOCK_ORDER_ENABLED=false")
                if args.once:
                    return 3
                time.sleep(settings.retry_seconds)
                continue
            config = KiwoomConfig.from_env(args.kiwoom_env_file)
            if config.mode != "mock":
                raise PermissionError("mock executor requires KIWOOM_MODE=mock")
            if not config.live_trading_enabled:
                raise PermissionError("mock order switch is disabled")
            client = KiwoomClient(config)
            client.token()
            if not account_validated:
                account_check = verify_expected_account(client)
                if not account_check["matches"]:
                    report(
                        "waiting_account",
                        (
                            f"키움 계좌 불일치 · HTS {account_check['expected_masked']}"
                            f" · REST {account_check['actual_masked']}"
                        ),
                        broker_account_ready=False,
                        expected_account=account_check["expected_masked"],
                        actual_account=account_check["actual_masked"],
                    )
                    if args.once:
                        return 6
                    time.sleep(settings.retry_seconds)
                    continue
                account_validated = True
            if datetime.now(KST) < settings.start_at:
                report(
                    "scheduled",
                    f"모의계좌 인증 정상 · {settings.start_at.isoformat()}부터 주문 전달",
                    start_at=settings.start_at.isoformat(),
                    start_after_id=settings.start_after_id,
                )
                if args.once:
                    return 0
                time.sleep(min(settings.retry_seconds, 60.0))
                continue
            executor = KiwoomMockExecutor(database_url, client, settings)
            counts = executor.process_once()
            report(
                "running",
                "키움 모의계좌 주문 전달 중" if any(counts.values()) else "정상 실행 중 · 진입/청산 신호 대기",
                counts=counts,
                start_at=settings.start_at.isoformat(),
                start_after_id=settings.start_after_id,
            )
            if args.once:
                return 0
            time.sleep(settings.interval_seconds)
        except (ValueError, PermissionError) as exc:
            detail = safe_error(exc, config)
            if "Missing Kiwoom credentials" in detail:
                detail = "모의투자 App Key/App Secret 파일 대기"
            report("waiting_credentials", detail)
            if args.once:
                return 4
            time.sleep(settings.retry_seconds)
        except Exception as exc:
            report("error", safe_error(exc, config))
            if args.once:
                return 5
            time.sleep(settings.retry_seconds)
        finally:
            if executor is not None:
                executor.close()
    report("stopped", "프로세스 종료")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
