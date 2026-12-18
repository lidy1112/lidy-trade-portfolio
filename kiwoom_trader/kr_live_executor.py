"""Domestic Korean paper-to-Kiwoom live execution bridge.

The bridge mirrors only new Korean strategy intents into the linked live
account.  It is deliberately conservative:

* a start-time gate prevents orders before the configured session time;
* every BUY is capped at both the daily and per-symbol KRW limits;
* broker-reported symbol buying power and holdings are authoritative;
* insufficient cash is deferred rather than sent as an oversized order;
* every intent has a durable, unique audit row before a network order call;
* validation mode never calls ``domestic_order``.

The executor is separate from the paper engine so a paper fill cannot be
mistaken for a live execution.  The live account remains the source of truth
for actual fills; the audit ledger is only an idempotency and diagnostics log.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import time
import zlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pg8000.dbapi

from kis_us_trader.config import load_dotenv

from .client import KiwoomClient, KiwoomError
from .config import KiwoomConfig
from .mock_executor import (
    broker_amount,
    domestic_code,
    extract_order_no,
    margin_limits,
    safe_error,
    verify_expected_account,
)


KST = timezone(timedelta(hours=9))
ACTIVE_STATUSES = ("PENDING", "SUBMITTED", "PARTIAL", "FILLED", "UNKNOWN")
PROTECTIVE_SELL_TOKENS = (
    "stop",
    "손절",
    "익절",
    "take-profit",
    "risk",
    "mandatory",
    "manual-close",
    "청산",
)
KR_REGULAR_CLOSE_MINUTES = 15 * 60 + 30


def _env_values(path: str | Path) -> dict[str, str]:
    values: dict[str, str] = {}
    env_path = Path(path)
    if not env_path.is_file():
        return values
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _value(values: dict[str, str], name: str, default: str = "") -> str:
    return os.environ.get(name, values.get(name, default)).strip()


def _decimal(value: Any, default: str = "0") -> Decimal:
    try:
        return Decimal(str(value if value not in (None, "") else default).replace(",", ""))
    except (InvalidOperation, ValueError):
        return Decimal(default)


def _rows(payload: dict[str, Any], *keys: str) -> list[dict[str, Any]]:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, dict):
            return [value]
        if isinstance(value, list):
            return [row for row in value if isinstance(row, dict)]
    output = payload.get("output")
    if isinstance(output, dict):
        return [output]
    if isinstance(output, list):
        return [row for row in output if isinstance(row, dict)]
    return []


def _orderable_cash(payload: dict[str, Any]) -> Decimal:
    """Extract the conservative cash-only domestic orderable amount.

    ``kt00001`` exposes several orderable fields.  The 100%-cash field is
    preferred; margin/credit fields are intentionally ignored for live cash
    operation.  The fallback is useful for account variants that return only
    ``ord_alow_amt``.
    """
    preferred = (
        "100stk_ord_alow_amt",
        "100_stk_ord_alow_amt",
        "ord_alow_amt",
        "ord_alowa",
        "pymn_alow_amt",
    )
    for key in preferred:
        amount = broker_amount(payload.get(key))
        if amount > 0:
            return amount
    candidates: list[Decimal] = []
    for key, value in payload.items():
        normalized = str(key).lower()
        if "ord_alow" in normalized and "profa" not in normalized:
            amount = broker_amount(value)
            if amount > 0:
                candidates.append(amount)
    return max(candidates, default=Decimal("0"))


def _holding_quantity(row: dict[str, Any]) -> int:
    return max(
        0,
        int(
            _decimal(
                row.get("trde_able_qty")
                or row.get("rmnd_qty")
                or row.get("hldg_qty")
                or row.get("qty")
            )
        ),
    )


def _row_code(row: dict[str, Any]) -> str:
    return (
        str(row.get("stk_cd") or row.get("pdno") or row.get("symbol") or "")
        .strip()
        .upper()
        .lstrip("A")
    )


def _json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    return value


def _db(database_url: str):
    if not database_url:
        raise ValueError("DATABASE_URL is required")
    parsed = urlparse(database_url)
    return pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )


@dataclass(frozen=True)
class KRLiveSettings:
    start_at: datetime
    start_after_id: int = 0
    poll_seconds: float = 5.0
    batch_size: int = 20
    status_file: Path = Path("logs/kiwoom-kr-live-executor-status.json")
    auto_enabled: bool = False
    confirmation: str = "KR-LIVE-AUTO"
    max_order_notional_krw: Decimal = Decimal("20000000")
    max_daily_buy_notional_krw: Decimal = Decimal("20000000")
    max_symbol_notional_krw: Decimal = Decimal("10000000")
    max_order_quantity: int = 0
    allow_market_buy: bool = False
    account_timeout_seconds: float = 30.0
    manual_manage_enabled: bool = True
    manual_poll_seconds: float = 30.0
    manual_take_profit_pct: Decimal = Decimal("0.012")
    manual_stop_loss_pct: Decimal = Decimal("0.010")

    @classmethod
    def from_env(cls, env_file: str | Path = ".env.kiwoom.kr.live") -> "KRLiveSettings":
        values = _env_values(env_file)
        raw_start = _value(values, "KIWOOM_KR_LIVE_START_AT", "")
        if not raw_start:
            raise ValueError("KIWOOM_KR_LIVE_START_AT is required")
        start_at = datetime.fromisoformat(raw_start)
        if start_at.tzinfo is None:
            start_at = start_at.replace(tzinfo=KST)
        return cls(
            start_at=start_at.astimezone(KST),
            start_after_id=max(0, int(_value(values, "KIWOOM_KR_LIVE_START_AFTER_ID", "0"))),
            poll_seconds=max(2.0, float(_value(values, "KIWOOM_KR_LIVE_POLL_SECONDS", "5"))),
            batch_size=max(1, min(100, int(_value(values, "KIWOOM_KR_LIVE_BATCH_SIZE", "20")))),
            status_file=Path(
                _value(values, "KIWOOM_KR_LIVE_STATUS_FILE", "logs/kiwoom-kr-live-executor-status.json")
            ).expanduser(),
            auto_enabled=_value(values, "KIWOOM_KR_LIVE_AUTO_ENABLED", "false").lower()
            in {"1", "true", "yes", "on"},
            confirmation=_value(values, "KIWOOM_KR_LIVE_CONFIRMATION", "KR-LIVE-AUTO") or "KR-LIVE-AUTO",
            max_order_notional_krw=max(
                Decimal("0"), _decimal(_value(values, "KIWOOM_KR_LIVE_MAX_ORDER_NOTIONAL_KRW", "20000000"))
            ),
            max_daily_buy_notional_krw=max(
                Decimal("0"), _decimal(_value(values, "KIWOOM_KR_LIVE_MAX_DAILY_BUY_NOTIONAL_KRW", "20000000"))
            ),
            max_symbol_notional_krw=max(
                Decimal("0"), _decimal(_value(values, "KIWOOM_KR_LIVE_MAX_SYMBOL_NOTIONAL_KRW", "10000000"))
            ),
            max_order_quantity=max(0, int(_value(values, "KIWOOM_KR_LIVE_MAX_ORDER_QUANTITY", "0"))),
            allow_market_buy=_value(values, "KIWOOM_KR_LIVE_ALLOW_MARKET_BUY", "false").lower()
            in {"1", "true", "yes", "on"},
            account_timeout_seconds=max(
                10.0, float(_value(values, "KIWOOM_KR_LIVE_ACCOUNT_TIMEOUT_SECONDS", "30"))
            ),
            manual_manage_enabled=_value(values, "KIWOOM_KR_LIVE_MANAGE_MANUAL_POSITIONS", "true").lower()
            in {"1", "true", "yes", "on"},
            manual_poll_seconds=max(
                15.0, float(_value(values, "KIWOOM_KR_LIVE_MANUAL_POLL_SECONDS", "30"))
            ),
            manual_take_profit_pct=max(
                Decimal("0"), _decimal(_value(values, "KIWOOM_KR_LIVE_MANUAL_TAKE_PROFIT_PCT", "0.012"))
            ),
            manual_stop_loss_pct=max(
                Decimal("0"), _decimal(_value(values, "KIWOOM_KR_LIVE_MANUAL_STOP_LOSS_PCT", "0.010"))
            ),
        )


def ensure_schema(database_url: str) -> None:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS kiwoom_kr_live_auto_ledger (
                id BIGSERIAL PRIMARY KEY,
                paper_trade_id BIGINT NOT NULL UNIQUE,
                account_id TEXT NOT NULL,
                side TEXT NOT NULL,
                symbol TEXT NOT NULL,
                quantity NUMERIC(20,8) NOT NULL,
                reference_price NUMERIC(20,8) NOT NULL,
                requested_notional NUMERIC(20,6) NOT NULL,
                execute_requested BOOLEAN NOT NULL DEFAULT FALSE,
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
            CREATE INDEX IF NOT EXISTS idx_kiwoom_kr_live_auto_day
            ON kiwoom_kr_live_auto_ledger(created_at,side,status,symbol)
            """
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


def _paper_trades(database_url: str, after_id: int, start_at: datetime, limit: int) -> list[dict[str, Any]]:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT t.id,t.account_id,t.ts,t.side,t.symbol,t.exchange,t.qty,t.price,
                   t.reason,t.strategy_snapshot
              FROM paper_trades t
              JOIN paper_accounts a ON a.account_id=t.account_id
             WHERE a.market='KR' AND t.id>%s AND t.ts>=%s
               AND UPPER(t.side) IN ('BUY','SELL')
               AND COALESCE(t.strategy_snapshot->>'manual','false') <> 'true'
             ORDER BY t.id ASC
             LIMIT %s
            """,
            (after_id, start_at, limit),
        )
        result: list[dict[str, Any]] = []
        for row in cur.fetchall():
            result.append(
                {
                    "id": int(row[0]),
                    "account_id": str(row[1]),
                    "time": row[2],
                    "side": str(row[3]).upper(),
                    "symbol": domestic_code(str(row[4])),
                    "exchange": str(row[5] or "KRX").upper(),
                    "quantity": _decimal(row[6]),
                    "price": _decimal(row[7]),
                    "reason": str(row[8] or ""),
                    "strategy_snapshot": row[9] if isinstance(row[9], dict) else {},
                }
            )
        return result
    finally:
        cur.close()
        conn.close()


def _daily_used(database_url: str, *, symbol: str = "") -> Decimal:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        start = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
        placeholders = ",".join(["%s"] * len(ACTIVE_STATUSES))
        query = f"""
            SELECT COALESCE(SUM(requested_notional),0)
              FROM kiwoom_kr_live_auto_ledger
             WHERE created_at >= %s AND side='BUY' AND execute_requested=TRUE
               AND status IN ({placeholders})
        """
        params: list[Any] = [start.astimezone(timezone.utc), *ACTIVE_STATUSES]
        if symbol:
            query += " AND symbol=%s"
            params.append(symbol)
        cur.execute(query, params)
        row = cur.fetchone()
        return _decimal(row[0] if row else 0)
    finally:
        cur.close()
        conn.close()


def _has_active_live_orders(database_url: str) -> bool:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT 1 FROM kiwoom_kr_live_auto_ledger
             WHERE execute_requested=TRUE AND status IN ('PENDING','SUBMITTED','PARTIAL','UNKNOWN')
             LIMIT 1
            """
        )
        return cur.fetchone() is not None
    finally:
        cur.close()
        conn.close()


def _reconcile_executions(database_url: str, client: KiwoomClient) -> int:
    """Fold broker cumulative fills into the domestic live audit ledger."""
    try:
        response = client.domestic_executions()
    except Exception:
        # Reconciliation is best effort.  A temporary TR/rate-limit error
        # must not stop new signals or turn an already submitted order into a
        # duplicate order.
        return 0
    rows = _rows(response, "cntr", "output")
    if not rows:
        return 0
    conn = _db(database_url)
    cur = conn.cursor()
    changed = 0
    try:
        for row in rows:
            order_no = str(row.get("ord_no") or row.get("odno") or row.get("order_no") or "").strip()
            filled = broker_amount(
                row.get("cntr_qty") or row.get("tot_cntr_qty") or row.get("ccld_qty") or row.get("filled_qty")
            )
            if not order_no or filled <= 0:
                continue
            cur.execute(
                "SELECT id,quantity,status FROM kiwoom_kr_live_auto_ledger WHERE order_no=%s ORDER BY id DESC LIMIT 1",
                (order_no,),
            )
            found = cur.fetchone()
            if not found:
                continue
            ledger_id, requested_quantity, old_status = found
            requested = _decimal(requested_quantity)
            status = "FILLED" if filled >= requested else "PARTIAL"
            if old_status == status:
                continue
            cur.execute(
                """
                UPDATE kiwoom_kr_live_auto_ledger
                   SET status=%s,response=response || %s::jsonb,updated_at=NOW()
                 WHERE id=%s
                """,
                (status, json.dumps({"execution": _json_safe(row)}, ensure_ascii=False), ledger_id),
            )
            changed += 1
        conn.commit()
        return changed
    except Exception:
        conn.rollback()
        return 0
    finally:
        cur.close()
        conn.close()


def manual_exit_reason(
    *,
    avg_price: Decimal,
    current_price: Decimal,
    take_profit_pct: Decimal,
    stop_loss_pct: Decimal,
) -> str:
    """Return a deterministic exit reason for a manually held position."""
    if avg_price <= 0 or current_price <= 0:
        return ""
    change = current_price / avg_price - Decimal("1")
    if take_profit_pct > 0 and change >= take_profit_pct:
        return f"manual-close take-profit +{change * 100:.2f}%"
    if stop_loss_pct > 0 and change <= -stop_loss_pct:
        return f"manual-close stop-loss {change * 100:.2f}%"
    return ""


def _existing(database_url: str, paper_trade_id: int) -> dict[str, Any] | None:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT status,order_no,quantity,requested_notional FROM kiwoom_kr_live_auto_ledger WHERE paper_trade_id=%s",
            (paper_trade_id,),
        )
        row = cur.fetchone()
        if not row:
            return None
        return {"status": str(row[0]), "order_no": str(row[1] or ""), "quantity": _decimal(row[2]), "requested_notional": _decimal(row[3])}
    finally:
        cur.close()
        conn.close()


def _record(
    database_url: str,
    trade: dict[str, Any],
    *,
    quantity: int,
    notional: Decimal,
    status: str,
    execute: bool,
    detail: str = "",
    response: dict[str, Any] | None = None,
    order_no: str = "",
    error: str = "",
) -> None:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            INSERT INTO kiwoom_kr_live_auto_ledger
                (paper_trade_id,account_id,side,symbol,quantity,reference_price,
                 requested_notional,execute_requested,status,order_no,reason,request,response,error,submitted_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,NULLIF(%s,''),%s,%s::jsonb,%s::jsonb,NULLIF(%s,''),
                    CASE WHEN %s IN ('PENDING','SUBMITTED') THEN NOW() ELSE NULL END)
            ON CONFLICT (paper_trade_id) DO UPDATE SET
                quantity=EXCLUDED.quantity,requested_notional=EXCLUDED.requested_notional,
                execute_requested=EXCLUDED.execute_requested,status=EXCLUDED.status,
                order_no=COALESCE(NULLIF(EXCLUDED.order_no,''),kiwoom_kr_live_auto_ledger.order_no),
                response=EXCLUDED.response,error=EXCLUDED.error,updated_at=NOW(),
                submitted_at=CASE WHEN EXCLUDED.status IN ('PENDING','SUBMITTED')
                                  THEN COALESCE(kiwoom_kr_live_auto_ledger.submitted_at,NOW())
                                  ELSE kiwoom_kr_live_auto_ledger.submitted_at END
            """,
            (
                trade["id"], trade["account_id"], trade["side"], trade["symbol"], quantity,
                trade["price"], notional, execute, status, order_no, detail or trade["reason"],
                json.dumps({"paper_trade_id": trade["id"], "exchange": trade["exchange"]}, ensure_ascii=False),
                json.dumps(_json_safe(response or {}), ensure_ascii=False), error, status,
            ),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


def _write_status(path: Path, state: str, detail: str, **extra: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"updated_at": datetime.now(KST).isoformat(), "state": state, "detail": detail, **_json_safe(extra)}
    tmp = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _protective_sell(trade: dict[str, Any]) -> bool:
    reason = str(trade.get("reason") or "").lower()
    return trade["side"] == "SELL" and any(token in reason for token in PROTECTIVE_SELL_TOKENS)


class KiwoomKRLiveGateway:
    def __init__(self, client: KiwoomClient, settings: KRLiveSettings) -> None:
        self.client = client
        self.settings = settings

    def account_status(self) -> dict[str, Any]:
        check = verify_expected_account(self.client)
        if not check["matches"]:
            raise PermissionError(
                f"live account mismatch: expected {check['expected_masked']}, actual {check['actual_masked']}"
            )
        deposit = self.client.domestic_deposit(query_type="3")
        balance = self.client.domestic_balance()
        positions: dict[str, int] = {}
        position_rows: list[dict[str, Any]] = []
        for row in _rows(balance, "acnt_evlt_remn_indv_tot"):
            code = _row_code(row)
            if code:
                quantity = _holding_quantity(row)
                positions[code] = quantity
                position_rows.append(
                    {
                        "symbol": code,
                        "name": str(row.get("stk_nm") or code),
                        "quantity": quantity,
                        "avg_price": broker_amount(row.get("pur_pric") or row.get("avg_prc")),
                        "current_price": broker_amount(row.get("cur_prc") or row.get("now_prc")),
                        "market_value": broker_amount(row.get("evlt_amt")),
                    }
                )
        return {
            "connected": True,
            "account": check["actual_masked"],
            "expected_account": check["expected_masked"],
            "account_mismatch": False,
            "deposit": deposit,
            "balance": balance,
            "orderable_cash": _orderable_cash(deposit),
            "positions": positions,
            "position_rows": position_rows,
        }

    def symbol_cash_capacity(self, symbol: str, price: Decimal) -> Decimal:
        response = self.client.domestic_margin_capacity(symbol, str(price.quantize(Decimal("1"), rounding=ROUND_DOWN)))
        cash, _margin, _rate = margin_limits(response)
        return cash

    def submit(self, trade: dict[str, Any], quantity: int, *, execute: bool) -> dict[str, Any]:
        if not execute:
            return {"status": "VALIDATED", "quantity": quantity}
        market = _protective_sell(trade)
        price = trade["price"].quantize(Decimal("1"), rounding=ROUND_DOWN)
        response = self.client.domestic_order(
            trade["side"].lower(),
            trade["symbol"],
            quantity,
            price="" if market else str(price),
            exchange="KRX",
            market=market,
        )
        return {"status": "SUBMITTED", "quantity": quantity, "response": response, "order_no": extract_order_no(response)}


def _quantity_for_trade(
    database_url: str,
    trade: dict[str, Any],
    account: dict[str, Any],
    settings: KRLiveSettings,
    gateway: KiwoomKRLiveGateway,
) -> tuple[int, Decimal, str]:
    if trade["quantity"] <= 0 or trade["quantity"] != trade["quantity"].to_integral_value() or trade["price"] <= 0:
        return 0, Decimal("0"), "paper trade has invalid quantity or price"
    price = trade["price"]
    quantity = int(trade["quantity"])
    if settings.max_order_quantity > 0:
        quantity = min(quantity, settings.max_order_quantity)
    if trade["side"] == "SELL":
        held = int(account.get("positions", {}).get(trade["symbol"], 0))
        quantity = min(quantity, held)
        if quantity <= 0:
            return 0, Decimal("0"), "broker holding is not available yet; deferred"
        return quantity, price * quantity, ""

    daily_used = _daily_used(database_url)
    symbol_used = _daily_used(database_url, symbol=trade["symbol"])
    limits: list[Decimal] = [price * quantity]
    if settings.max_order_notional_krw > 0:
        limits.append(settings.max_order_notional_krw)
    if settings.max_daily_buy_notional_krw > 0:
        limits.append(max(Decimal("0"), settings.max_daily_buy_notional_krw - daily_used))
    if settings.max_symbol_notional_krw > 0:
        limits.append(max(Decimal("0"), settings.max_symbol_notional_krw - symbol_used))
    broker_cash = min(account.get("orderable_cash", Decimal("0")), gateway.symbol_cash_capacity(trade["symbol"], price))
    if broker_cash <= 0:
        return 0, Decimal("0"), "broker reports no cash orderable amount; deferred"
    limits.append(broker_cash)
    allowed_notional = min(limits)
    quantity = min(quantity, int(allowed_notional / price))
    if quantity <= 0:
        return 0, Decimal("0"), f"available cash/caps leave no affordable whole-share quantity; deferred"
    return quantity, price * quantity, ""


def _known_live_symbols(database_url: str) -> set[str]:
    """Return symbols with a non-zero position created by this bridge."""
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT symbol,
                   COALESCE(SUM(CASE WHEN side='BUY' THEN quantity ELSE -quantity END),0)
              FROM kiwoom_kr_live_auto_ledger
             WHERE execute_requested=TRUE
               AND status IN ('PENDING','SUBMITTED','PARTIAL','FILLED','UNKNOWN')
             GROUP BY symbol
            """
        )
        return {str(row[0]).upper() for row in cur.fetchall() if _decimal(row[1]) > 0}
    finally:
        cur.close()
        conn.close()


def _deterministic_position_id(prefix: str, symbol: str) -> int:
    # Negative ids cannot collide with positive paper_trade ids and are stable
    # across process restarts, unlike Python's randomized hash().
    day = datetime.now(KST).date().isoformat()
    digest = zlib.crc32(f"{prefix}:{day}:{symbol}".encode("utf-8")) & 0x7FFFFFFF
    return -(digest or 1)


def _manual_position_id(symbol: str) -> int:
    return _deterministic_position_id("manual", symbol)


def _forced_close_id(symbol: str) -> int:
    return _deterministic_position_id("forced-close", symbol)


def domestic_liquidation_window(reference: datetime | None = None) -> bool:
    """Return true during the ten minutes before the 15:30 KST close."""
    current = (reference or datetime.now(KST)).astimezone(KST)
    if current.weekday() >= 5:
        return False
    minutes = current.hour * 60 + current.minute
    return KR_REGULAR_CLOSE_MINUTES - 10 <= minutes < KR_REGULAR_CLOSE_MINUTES


def domestic_session_closed(reference: datetime | None = None) -> bool:
    current = (reference or datetime.now(KST)).astimezone(KST)
    if current.weekday() >= 5:
        return True
    minutes = current.hour * 60 + current.minute
    return minutes >= KR_REGULAR_CLOSE_MINUTES


def manage_manual_positions(
    database_url: str,
    gateway: KiwoomKRLiveGateway,
    account: dict[str, Any],
    settings: KRLiveSettings,
    *,
    execute: bool,
) -> dict[str, int]:
    """Manage broker positions not created by the paper-to-live bridge.

    Manual holdings use the same conservative domestic thresholds as the
    strategy engine.  A position is not force-sold merely because it exists;
    it is sold only after the configured take-profit/stop-loss threshold is
    reached.  Protective/manual closes use a market sell so a triggered risk
    exit is not left pending at a stale limit price.
    """
    counts = {"scanned": 0, "triggered": 0, "submitted": 0, "deferred": 0, "blocked": 0}
    if not settings.manual_manage_enabled:
        return counts
    known = _known_live_symbols(database_url)
    for row in account.get("position_rows") or []:
        symbol = str(row.get("symbol") or "").upper()
        quantity = int(row.get("quantity") or 0)
        avg_price = _decimal(row.get("avg_price"))
        current_price = _decimal(row.get("current_price"))
        if not symbol or quantity <= 0:
            continue
        counts["scanned"] += 1
        if symbol in known:
            continue
        reason = manual_exit_reason(
            avg_price=avg_price,
            current_price=current_price,
            take_profit_pct=settings.manual_take_profit_pct,
            stop_loss_pct=settings.manual_stop_loss_pct,
        )
        if not reason:
            continue
        counts["triggered"] += 1
        trade = {
            "id": _manual_position_id(symbol),
            "account_id": "manual-live",
            "side": "SELL",
            "symbol": symbol,
            "exchange": "KRX",
            "quantity": Decimal(quantity),
            "price": current_price,
            "reason": reason,
        }
        existing = _existing(database_url, trade["id"])
        if existing and existing["status"] in {"PENDING", "SUBMITTED", "UNKNOWN", "PARTIAL", "FILLED"}:
            continue
        notional = current_price * quantity
        if execute:
            _record(
                database_url,
                trade,
                quantity=quantity,
                notional=notional,
                status="PENDING",
                execute=True,
                detail=reason,
            )
        try:
            result = gateway.submit(trade, quantity, execute=execute)
        except Exception as exc:
            if execute:
                _record(
                    database_url,
                    trade,
                    quantity=quantity,
                    notional=notional,
                    status="UNKNOWN",
                    execute=True,
                    detail="manual position exit response ambiguous",
                    error=safe_error(exc, gateway.client.config),
                )
                counts["blocked"] += 1
                continue
            raise
        status = str(result.get("status") or "VALIDATED")
        _record(
            database_url,
            trade,
            quantity=quantity,
            notional=notional,
            status=status,
            execute=execute,
            detail=reason,
            response=result.get("response") if isinstance(result.get("response"), dict) else {},
            order_no=str(result.get("order_no") or ""),
        )
        counts["submitted" if status == "SUBMITTED" else "triggered"] += 1
    return counts


def force_liquidate_positions(
    database_url: str,
    gateway: KiwoomKRLiveGateway,
    account: dict[str, Any],
    *,
    execute: bool,
) -> dict[str, int]:
    """Market-sell every broker position during the domestic close window."""
    counts = {"scanned": 0, "submitted": 0, "filled": 0, "blocked": 0}
    for row in account.get("position_rows") or []:
        symbol = str(row.get("symbol") or "").upper()
        quantity = int(row.get("quantity") or 0)
        price = _decimal(row.get("current_price"))
        if not symbol or quantity <= 0:
            continue
        counts["scanned"] += 1
        trade = {
            "id": _forced_close_id(symbol),
            "account_id": "forced-close",
            "side": "SELL",
            "symbol": symbol,
            "exchange": "KRX",
            "quantity": Decimal(quantity),
            "price": price,
            "reason": "mandatory-close 15:20 KST",
        }
        existing = _existing(database_url, trade["id"])
        if existing and existing["status"] in {"PENDING", "SUBMITTED", "UNKNOWN", "PARTIAL", "FILLED"}:
            if existing["status"] == "FILLED":
                counts["filled"] += 1
            continue
        notional = price * quantity
        if execute:
            _record(
                database_url,
                trade,
                quantity=quantity,
                notional=notional,
                status="PENDING",
                execute=True,
                detail=trade["reason"],
            )
        try:
            result = gateway.submit(trade, quantity, execute=execute)
        except Exception as exc:
            if execute:
                _record(
                    database_url,
                    trade,
                    quantity=quantity,
                    notional=notional,
                    status="UNKNOWN",
                    execute=True,
                    detail="mandatory close response ambiguous",
                    error=safe_error(exc, gateway.client.config),
                )
                counts["blocked"] += 1
                continue
            raise
        status = str(result.get("status") or "VALIDATED")
        _record(
            database_url,
            trade,
            quantity=quantity,
            notional=notional,
            status=status,
            execute=execute,
            detail=trade["reason"],
            response=result.get("response") if isinstance(result.get("response"), dict) else {},
            order_no=str(result.get("order_no") or ""),
        )
        if status == "SUBMITTED":
            counts["submitted"] += 1
        elif status == "VALIDATED":
            counts["submitted"] += 1
    return counts


def validate_once(
    database_url: str,
    gateway: KiwoomKRLiveGateway,
    settings: KRLiveSettings,
    *,
    execute: bool = False,
    manage_manual: bool = False,
) -> dict[str, Any]:
    now = datetime.now(KST)
    if now < settings.start_at:
        return {
            "state": "scheduled",
            "detail": f"실거래 시작 시각 대기: {settings.start_at.isoformat()}",
            "counts": {"seen": 0, "validated": 0, "submitted": 0, "deferred": 0, "blocked": 0},
            "last_id": settings.start_after_id,
            "account": {},
        }
    if execute and not settings.auto_enabled:
        raise PermissionError("KIWOOM_KR_LIVE_AUTO_ENABLED is false")
    if domestic_liquidation_window(now):
        account = gateway.account_status()
        forced = force_liquidate_positions(
            database_url, gateway, account, execute=execute
        )
        return {
            "state": "liquidating",
            "detail": "국내장 15:20 강제 전량청산 창구",
            "counts": {"seen": 0, "validated": 0, "submitted": 0, "deferred": 0, "blocked": 0},
            "manual": {},
            "forced": forced,
            "last_id": settings.start_after_id,
            "account": account,
        }
    if domestic_session_closed(now):
        return {
            "state": "closed",
            "detail": "국내장 종료 후 신규 주문 차단",
            "counts": {"seen": 0, "validated": 0, "submitted": 0, "deferred": 0, "blocked": 0},
            "manual": {},
            "forced": {},
            "last_id": settings.start_after_id,
            "account": {},
        }
    if execute and _has_active_live_orders(database_url):
        _reconcile_executions(database_url, gateway.client)
    trades = _paper_trades(database_url, settings.start_after_id, settings.start_at, settings.batch_size)
    counts = {"seen": 0, "validated": 0, "submitted": 0, "deferred": 0, "blocked": 0}
    if not trades and not manage_manual:
        return {"state": "running" if execute else "validation", "detail": "new Korean paper intents 없음", "counts": counts, "manual": {}, "last_id": settings.start_after_id, "account": {}}
    account = gateway.account_status()
    manual_counts = manage_manual_positions(
        database_url, gateway, account, settings, execute=execute
    ) if manage_manual else {}
    if not trades:
        return {"state": "running" if execute else "validation", "detail": "manual positions checked; no paper intents", "counts": counts, "manual": manual_counts, "last_id": settings.start_after_id, "account": account}
    last_id = settings.start_after_id
    for trade in trades:
        counts["seen"] += 1
        existing = _existing(database_url, trade["id"])
        if existing and existing["status"] in {"VALIDATED", "SUBMITTED", "FILLED", "PARTIAL"}:
            last_id = max(last_id, trade["id"])
            continue
        try:
            quantity, notional, reason = _quantity_for_trade(database_url, trade, account, settings, gateway)
        except KiwoomError as exc:
            quantity, notional, reason = 0, Decimal("0"), f"broker preflight failed; deferred: {safe_error(exc, gateway.client.config)}"
        if quantity <= 0:
            status = "DEFERRED" if "deferred" in reason else "BLOCKED"
            _record(database_url, trade, quantity=0, notional=Decimal("0"), status=status, execute=execute, detail=reason, error=reason)
            counts["deferred" if status == "DEFERRED" else "blocked"] += 1
            if status != "DEFERRED":
                last_id = max(last_id, trade["id"])
            else:
                # Preserve paper-intent order.  A later intent must not move
                # the cursor past a cash/holding-deferred trade that will be
                # retried after the broker account is funded or filled.
                break
            continue
        if execute:
            # Claim the paper intent before the network call.  If the broker
            # accepts the order but the HTTP response is lost, the UNKNOWN
            # row prevents a later poll from issuing a duplicate order.
            _record(
                database_url,
                trade,
                quantity=quantity,
                notional=notional,
                status="PENDING",
                execute=True,
                detail="live order request pending",
            )
        try:
            result = gateway.submit(trade, quantity, execute=execute)
        except Exception as exc:
            if execute:
                _record(
                    database_url,
                    trade,
                    quantity=quantity,
                    notional=notional,
                    status="UNKNOWN",
                    execute=True,
                    detail="live order response ambiguous",
                    error=safe_error(exc, gateway.client.config),
                )
                counts["blocked"] += 1
                last_id = max(last_id, trade["id"])
                continue
            raise
        status = str(result.get("status") or "VALIDATED")
        detail = "validation-only; no live order sent" if not execute else status
        if status == "SUBMITTED":
            counts["submitted"] += 1
        else:
            counts["validated"] += 1
        last_id = max(last_id, trade["id"])
        _record(
            database_url,
            trade,
            quantity=quantity,
            notional=notional,
            status=status,
            execute=execute,
            detail=detail,
            response=result.get("response") if isinstance(result.get("response"), dict) else {},
            order_no=str(result.get("order_no") or ""),
        )
    return {"state": "running" if execute else "validation", "detail": "completed", "counts": counts, "last_id": last_id, "account": account}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Guarded Korean paper-to-Kiwoom live bridge")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--kiwoom-env-file", default=".env.kiwoom.kr.live")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--execute", action="store_true", help="send live domestic orders")
    parser.add_argument("--confirm-live", action="store_true", help="required with --execute")
    args = parser.parse_args(argv)
    load_dotenv(args.env_file)
    load_dotenv(args.kiwoom_env_file)
    database_url = os.getenv("DATABASE_URL", "").strip()
    try:
        settings = KRLiveSettings.from_env(args.kiwoom_env_file)
        if args.execute and not args.confirm_live:
            raise PermissionError("--confirm-live is required with --execute")
        config = KiwoomConfig.from_env(args.kiwoom_env_file)
        if config.mode != "live":
            raise PermissionError("Korean live executor refuses non-live credentials")
        if args.execute and not config.live_trading_enabled:
            raise PermissionError("KIWOOM_LIVE_TRADING_ENABLED must be true")
        client = KiwoomClient(config)
        gateway = KiwoomKRLiveGateway(client, settings)
        ensure_schema(database_url)
    except Exception as exc:
        _write_status(settings.status_file if "settings" in locals() else Path("logs/kiwoom-kr-live-executor-status.json"), "error", str(exc)[:500])
        print(f"error: {exc}", flush=True)
        return 4

    running = True

    def stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    last_id = settings.start_after_id
    last_manual_check = 0.0
    while running:
        current = KRLiveSettings(**{**settings.__dict__, "start_after_id": last_id})
        try:
            manual_due = (
                settings.manual_manage_enabled
                and time.monotonic() - last_manual_check >= settings.manual_poll_seconds
            )
            if manual_due:
                last_manual_check = time.monotonic()
            result = validate_once(
                database_url,
                gateway,
                current,
                execute=args.execute,
                manage_manual=manual_due,
            )
            last_id = int(result.get("last_id") or last_id)
            counts = result.get("counts") or {}
            state = str(result.get("state") or ("running" if args.execute else "validation"))
            if state == "scheduled":
                detail = str(result.get("detail") or "start time pending")
            elif state == "liquidating":
                forced = result.get("forced") or {}
                detail = (
                    f"장 마감 전 전량청산 · 대상 {forced.get('scanned', 0)} · "
                    f"제출 {forced.get('submitted', 0)} · 체결확인 {forced.get('filled', 0)}"
                )
            elif state == "closed":
                detail = "국내장 종료 · 신규 주문 차단"
            elif args.execute:
                detail = f"실계좌 자동매매 · 제출 {counts.get('submitted', 0)} · 대기 {counts.get('deferred', 0)}"
            else:
                detail = "드라이런 완료 · 실계좌 주문 없음"
            _write_status(
                settings.status_file,
                state,
                detail,
                mode="execute" if args.execute else "validate",
                start_at=settings.start_at.isoformat(),
                start_after_id=last_id,
                counts=counts,
                manual=result.get("manual") or {},
                forced=result.get("forced") or {},
                account=result.get("account") or {},
                limits={
                    "max_order_notional_krw": settings.max_order_notional_krw,
                    "max_daily_buy_notional_krw": settings.max_daily_buy_notional_krw,
                    "max_symbol_notional_krw": settings.max_symbol_notional_krw,
                    "max_order_quantity": settings.max_order_quantity,
                    "manual_take_profit_pct": settings.manual_take_profit_pct,
                    "manual_stop_loss_pct": settings.manual_stop_loss_pct,
                },
            )
            if args.once:
                return 0
            time.sleep(settings.poll_seconds)
        except Exception as exc:
            _write_status(settings.status_file, "blocked", str(exc)[:500], mode="execute" if args.execute else "validate", start_after_id=last_id)
            if args.once:
                return 5
            time.sleep(max(settings.poll_seconds, 15.0))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
