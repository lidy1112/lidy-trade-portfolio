from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import pg8000.dbapi
import requests

from kis_us_trader.config import load_dotenv

from .client import KiwoomClient
from .config import KiwoomConfig
from .mock_executor import verify_expected_account


KST = timezone(timedelta(hours=9))
ET = ZoneInfo("America/New_York")
ACTIVE_STATUSES = ("PENDING", "SUBMITTED", "PARTIAL", "UNKNOWN")
FILLED_STATUSES = ("FILLED", "PARTIAL", "PARTIALLY_FILLED")
US_EXCHANGES = {"ND", "NY", "NA"}


def us_market_day_start(reference: datetime | None = None) -> datetime:
    current = reference or datetime.now(KST)
    local = current.astimezone(ET)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(KST)
# Kiwoom's overseas quote lookup is not a reliable discovery mechanism for
# every ETF (especially newly listed NYSE Arca products).  Keep the exchange
# explicit for instruments whose listing venue is stable so an order is not
# retried through the wrong venue until the API rate limit is exhausted.
US_EXCHANGE_OVERRIDES = {
    # NYSE common stocks observed in the Kiwoom mock account.  Candidate
    # snapshots can inherit the collector's generic ``ND`` fallback; using
    # that value for these symbols makes both entries and protective exits
    # fail with Kiwoom 1903.
    "FDXF": "NY", "RTX": "NY", "GLW": "NY", "CAH": "NY",
    "QQQ": "ND",
    "TQQQ": "ND",
    "SQQQ": "ND",
    "SOXL": "NY",
    "SOXS": "NY",
    "IRE": "NY",
    "AGPU": "ND", "STIM": "ND",
    # Tradr 2X Short SNDK Daily ETF trades on Cboe BZX (Kiwoom ``NA``).
    "SNDQ": "NA",
    # Direxion single-stock ETFs in this universe are Nasdaq-listed.
    "TSLL": "ND", "TSLS": "ND",
    "AAPU": "ND", "AAPD": "ND",
    "AMZU": "ND", "AMZD": "ND",
    "AVL": "ND", "AVS": "ND",
    "GGLL": "ND", "GGLS": "ND",
    "METU": "ND", "METD": "ND",
    "MSFU": "ND", "MSFD": "ND",
    "NVDU": "ND", "NVDD": "ND",
    "PLTU": "ND", "PLTD": "ND",
    # Direxion MUU/MUD are Nasdaq-listed single-stock ETFs.
    "MUU": "ND", "MUD": "ND",
    "NFXL": "ND", "NFXS": "ND",
    # Direxion ORCU/ORCS (ORCL Bull/Bear) began trading on Nasdaq.
    "ORCU": "ND", "ORCS": "ND",
    "TSMX": "ND", "TSMZ": "ND",
    "PALU": "ND", "PALD": "ND",
}


@dataclass(frozen=True)
class USPaperTrade:
    paper_trade_id: int
    account_id: str
    timestamp: datetime
    side: str
    symbol: str
    exchange: str
    quantity: Decimal
    reference_price: Decimal
    reason: str
    strategy_snapshot: dict[str, Any]


@dataclass(frozen=True)
class USExecutorSettings:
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
    limit_order_timeout_seconds: float
    limit_order_max_retries: int
    status_file: Path

    @classmethod
    def from_env(cls, *, interval_seconds: float | None = None) -> "USExecutorSettings":
        start_raw = os.getenv("KIWOOM_US_MOCK_START_AT", "").strip()
        if not start_raw:
            raise ValueError("KIWOOM_US_MOCK_START_AT is required")
        start_at = datetime.fromisoformat(start_raw)
        if start_at.tzinfo is None:
            start_at = start_at.replace(tzinfo=KST)
        account_prefix = os.getenv("KIWOOM_US_MOCK_ACCOUNT_PREFIX", "paper-").strip()
        if not account_prefix:
            raise ValueError("KIWOOM_US_MOCK_ACCOUNT_PREFIX must not be empty")
        return cls(
            enabled=env_enabled("KIWOOM_US_MOCK_ORDER_ENABLED"),
            start_at=start_at.astimezone(KST),
            start_after_id=max(0, int(os.getenv("KIWOOM_US_MOCK_START_AFTER_ID", "0"))),
            account_prefix=account_prefix,
            interval_seconds=max(
                0.5,
                interval_seconds
                if interval_seconds is not None
                else float(os.getenv("KIWOOM_US_MOCK_POLL_SECONDS", "2")),
            ),
            retry_seconds=max(10.0, float(os.getenv("KIWOOM_US_MOCK_RETRY_SECONDS", "60"))),
            batch_size=max(1, min(100, int(os.getenv("KIWOOM_US_MOCK_BATCH_SIZE", "20")))),
            max_order_notional=Decimal(os.getenv("KIWOOM_US_MOCK_MAX_ORDER_NOTIONAL", "10000")),
            max_daily_notional=Decimal(os.getenv("KIWOOM_US_MOCK_MAX_DAILY_NOTIONAL", "50000")),
            max_orders_per_day=max(1, int(os.getenv("KIWOOM_US_MOCK_MAX_ORDERS_PER_DAY", "100"))),
            limit_order_timeout_seconds=max(
                5.0, float(os.getenv("KIWOOM_US_MOCK_LIMIT_ORDER_TIMEOUT_SECONDS", "30"))
            ),
            limit_order_max_retries=max(0, int(os.getenv("KIWOOM_US_MOCK_LIMIT_ORDER_MAX_RETRIES", "3"))),
            status_file=Path(
                os.getenv("KIWOOM_US_MOCK_STATUS_FILE", "logs/kiwoom-us-mock-executor-status.json")
            ).expanduser(),
        )


def env_enabled(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def broker_decimal(value: Any) -> Decimal:
    raw = str(value or "").strip().replace(",", "").lstrip("+")
    if not raw:
        return Decimal("0")
    try:
        return Decimal(raw)
    except ArithmeticError:
        return Decimal("0")


def integer_quantity(quantity: Decimal) -> int:
    integral = quantity.to_integral_value()
    if quantity <= 0 or quantity != integral:
        raise ValueError(f"US stock quantity must be a positive integer: {quantity}")
    return int(integral)


def broker_capped_sellable_quantity(
    ledger_available: Decimal,
    paper_available: Decimal,
    strategy_pending_sells: Decimal,
    broker_available: Decimal,
    broker_pending_sells: Decimal,
    *,
    broker_authoritative: bool = False,
) -> Decimal:
    """Cap a strategy SELL by the broker's actually visible inventory.

    A paper BUY creates a local position before Kiwoom confirms the fill.  A
    fast strategy reversal must not use that optimistic local quantity to
    send a SELL the broker cannot accept.  The per-strategy ledger still
    determines ownership, while the account-level broker remainder is the
    absolute upper bound shared by every strategy.
    """
    broker_remaining = max(Decimal("0"), broker_available - broker_pending_sells)
    # A manual close consumes the local paper position when the intent is
    # recorded, before the broker executor sees it.  In that narrow case the
    # broker snapshot is the only durable inventory source left.  Account-wide
    # pending SELL reservations are still deducted, so this cannot oversell
    # the actual account position.
    if broker_authoritative:
        return broker_remaining
    strategy_available = max(
        Decimal("0"),
        ledger_available,
        paper_available - strategy_pending_sells,
    )
    return min(strategy_available, broker_remaining)


def normalize_symbol(symbol: str) -> str:
    value = symbol.strip().upper().replace(".", "/")
    if not value or len(value) > 12:
        raise ValueError(f"unsupported US stock symbol: {symbol}")
    return value


def normalize_exchange(value: str) -> str:
    exchange = value.strip().upper()
    aliases = {
        "NASDAQ": "ND",
        "NASD": "ND",
        "NAS": "ND",
        "NYSE": "NY",
        "NYS": "NY",
        "AMEX": "NA",
        "AMS": "NA",
    }
    exchange = aliases.get(exchange, exchange)
    return exchange if exchange in US_EXCHANGES else ""


def build_limit_retry_trade(
    trade: USPaperTrade,
    quantity: Decimal,
    reference_price: Decimal,
    exchange: str,
) -> USPaperTrade:
    """Reuse the broker-validated exchange instead of spending another TR."""
    normalized_exchange = normalize_exchange(exchange)
    if not normalized_exchange:
        raise ValueError(f"invalid retry exchange: {exchange}")
    return replace(
        trade,
        quantity=quantity,
        reference_price=reference_price,
        exchange=normalized_exchange,
    )


def broker_position_allocations(
    broker_positions: list[dict[str, Any]],
    ledger_rows: list[dict[str, Any]],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Allocate broker-held shares to strategies using *filled* orders only.

    Paper trades are created when a signal is generated, while the Kiwoom
    order can remain open or be rejected.  Therefore a paper SELL must never
    reduce the broker position until its ledger row is FILLED/PARTIAL.  The
    broker quantity is authoritative and the filled ledger is used only to
    decide which strategy owns it.
    """
    actual: dict[str, dict[str, Any]] = {}
    for position in broker_positions:
        quantity = broker_decimal(position.get("quantity"))
        if quantity <= 0:
            continue
        try:
            symbol = normalize_symbol(str(position.get("symbol") or ""))
        except ValueError:
            continue
        actual[symbol] = {
            **position,
            "symbol": str(position.get("symbol") or symbol).replace("/", "."),
            "quantity": quantity,
        }

    ownership: dict[tuple[str, str], Decimal] = {}
    for row in ledger_rows:
        if str(row.get("status") or "").upper() not in set(FILLED_STATUSES):
            continue
        account_id = str(row.get("account_id") or "")
        if not account_id:
            continue
        try:
            symbol = normalize_symbol(str(row.get("symbol") or ""))
        except ValueError:
            continue
        quantity = broker_decimal(row.get("quantity"))
        if quantity <= 0:
            continue
        side = str(row.get("side") or "").upper()
        if side not in {"BUY", "SELL"}:
            continue
        key = (account_id, symbol)
        if side == "BUY":
            ownership[key] = ownership.get(key, Decimal("0")) + quantity
            continue

        # The broker account is shared by strategy sleeves. A stale local
        # allocation used to let one sleeve submit more shares than it owned,
        # producing a negative sleeve and inflating another sleeve on the next
        # reconciliation. Consume the requested sleeve first, then attribute
        # any broker-confirmed overflow to the other actual owners in a stable
        # order. Per-strategy inventory therefore never becomes negative.
        own_fill = min(ownership.get(key, Decimal("0")), quantity)
        ownership[key] = max(Decimal("0"), ownership.get(key, Decimal("0")) - own_fill)
        overflow = quantity - own_fill
        if overflow <= 0:
            continue
        other_owners = sorted(
            (
                (owner_key, owner_quantity)
                for owner_key, owner_quantity in ownership.items()
                if owner_key[1] == symbol and owner_key != key and owner_quantity > 0
            ),
            key=lambda item: (-item[1], item[0][0]),
        )
        for owner_key, owner_quantity in other_owners:
            consumed = min(owner_quantity, overflow)
            ownership[owner_key] = owner_quantity - consumed
            overflow -= consumed
            if overflow <= 0:
                break

    by_symbol: dict[str, list[tuple[str, Decimal]]] = {}
    for (account_id, symbol), quantity in ownership.items():
        if quantity > 0 and symbol in actual:
            by_symbol.setdefault(symbol, []).append((account_id, quantity))

    allocations: dict[tuple[str, str], dict[str, Any]] = {}
    for symbol, owners in by_symbol.items():
        broker = actual[symbol]
        broker_qty = broker["quantity"]
        total = sum((quantity for _, quantity in owners), Decimal("0"))
        if total <= 0:
            continue
        # US stock positions are integer shares.  Preserve that invariant when
        # multiple strategies happen to hold the same symbol by distributing
        # the remainder deterministically to the largest owner first.
        remaining = broker_qty
        for index, (account_id, owner_qty) in enumerate(sorted(owners, key=lambda item: (-item[1], item[0]))):
            if index == len(owners) - 1:
                allocated = remaining
            else:
                allocated = (broker_qty * owner_qty / total).to_integral_value(rounding=ROUND_DOWN)
                allocated = min(allocated, remaining)
            remaining -= allocated
            if allocated <= 0:
                continue
            allocations[(account_id, symbol)] = {
                "account_id": account_id,
                "symbol": broker.get("symbol") or symbol.replace("/", "."),
                "exchange": normalize_exchange(str(broker.get("exchange") or "")),
                "quantity": allocated,
                "avg_price": broker_decimal(broker.get("avg_price")),
                "current_price": broker_decimal(broker.get("current_price")),
                "highest_price": broker_decimal(broker.get("current_price")),
            }
    return allocations


def broker_ledger_realized_pnl(rows: list[dict[str, Any]]) -> Decimal:
    """Rebuild account realized P/L from durable broker-confirmed fills."""
    inventory: dict[str, dict[str, Decimal]] = {}
    realized = Decimal("0")
    for row in rows:
        status = str(row.get("status") or "").upper()
        fill_quantity = broker_decimal(row.get("filled_quantity"))
        if fill_quantity <= 0 and status == "FILLED":
            fill_quantity = broker_decimal(row.get("original_quantity") or row.get("quantity"))
        if fill_quantity <= 0:
            continue
        symbol = str(row.get("symbol") or "").strip().upper().replace("/", ".")
        if not symbol:
            continue
        response = row.get("response") if isinstance(row.get("response"), dict) else {}
        execution = response.get("execution") if isinstance(response.get("execution"), dict) else response
        execution_symbol = str(
            execution.get("stk_cd") or execution.get("symbol") or execution.get("ticker") or ""
        ).strip().upper().replace("/", ".")
        if execution_symbol and execution_symbol != symbol:
            execution = {}
        fill_price = first_decimal(
            execution,
            "cntr_uv",
            "cntr_pric",
            "exec_pric",
            "fill_price",
            "ord_uv",
            "price",
        ) or broker_decimal(row.get("reference_price"))
        if fill_price <= 0:
            continue
        commission = first_decimal(
            execution,
            "trde_cmsn",
            "trade_commission",
            "commission",
            "fee",
            "cmsn",
        )
        tax = first_decimal(execution, "trde_tax", "tax")
        position = inventory.setdefault(
            symbol,
            {"quantity": Decimal("0"), "cost": Decimal("0")},
        )
        side = str(row.get("side") or "").upper()
        if side == "BUY":
            position["quantity"] += fill_quantity
            position["cost"] += fill_quantity * fill_price + commission
            continue
        if side != "SELL" or position["quantity"] <= 0:
            continue
        matched_quantity = min(position["quantity"], fill_quantity)
        average_cost = position["cost"] / position["quantity"]
        matched_cost = average_cost * matched_quantity
        fill_fraction = matched_quantity / fill_quantity
        realized += matched_quantity * fill_price - matched_cost - (commission + tax) * fill_fraction
        position["quantity"] -= matched_quantity
        position["cost"] -= matched_cost
    return realized


def strategy_cash_allocations(
    broker_cash: Decimal,
    broker_equity: Decimal,
    starting_equities: dict[str, Decimal],
    position_values: dict[str, Decimal],
    pending_buy_notional: dict[str, Decimal] | None = None,
) -> dict[str, Decimal]:
    """Allocate broker buying power to strategy sleeves.

    The signal engine keeps a local paper ledger, but Kiwoom is the
    authoritative account once mock execution is enabled.  Historical local
    cash drift must not shrink a $25k sleeve to a few hundred dollars.  Give
    each strategy its proportional equity budget, deduct broker-held
    positions, normalize to the broker's actual orderable cash, and reserve
    cash for BUY orders that are still in flight.
    """
    starts = {
        account_id: max(Decimal("0"), broker_decimal(value))
        for account_id, value in starting_equities.items()
    }
    total_start = sum(starts.values(), Decimal("0"))
    available_cash = max(Decimal("0"), broker_decimal(broker_cash))
    total_equity = max(Decimal("0"), broker_decimal(broker_equity))
    if not starts or total_start <= 0:
        return {}

    desired_cash = {
        account_id: max(
            Decimal("0"),
            total_equity * start / total_start
            - max(Decimal("0"), broker_decimal(position_values.get(account_id, Decimal("0")))),
        )
        for account_id, start in starts.items()
    }
    desired_total = sum(desired_cash.values(), Decimal("0"))
    if desired_total > 0:
        gross = {
            account_id: available_cash * desired / desired_total
            for account_id, desired in desired_cash.items()
        }
    else:
        gross = {
            account_id: available_cash * start / total_start
            for account_id, start in starts.items()
        }

    pending = pending_buy_notional or {}
    return {
        account_id: max(
            Decimal("0"),
            amount - max(Decimal("0"), broker_decimal(pending.get(account_id, Decimal("0")))),
        )
        for account_id, amount in gross.items()
    }


def reconciled_position_highest_price(
    current_high: Decimal,
    current_avg: Decimal,
    broker_avg: Decimal,
    broker_current: Decimal,
    *,
    previously_reconciled: bool,
) -> Decimal:
    """Discard provisional highs whenever Kiwoom establishes a new basis."""
    basis_changed = (
        not previously_reconciled
        or current_avg <= 0
        or broker_avg <= 0
        or abs(broker_avg - current_avg) > Decimal("0.000001")
    )
    confirmed_high = max(broker_avg, broker_current)
    return confirmed_high if basis_changed else max(current_high, confirmed_high)


def extract_order_no(response: dict[str, Any]) -> str:
    output = response.get("output") if isinstance(response.get("output"), dict) else {}
    for value in (
        response.get("ord_no"),
        response.get("order_no"),
        response.get("odno"),
        output.get("ord_no"),
        output.get("ODNO"),
    ):
        if value not in (None, ""):
            return str(value)
    return ""


def result_rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    rows = payload.get("result_list") or payload.get("output") or payload.get("output1") or []
    if isinstance(rows, dict):
        rows = [rows]
    return [row for row in rows if isinstance(row, dict)]


def first_decimal(row: dict[str, Any], *keys: str) -> Decimal:
    for key in keys:
        if row.get(key) not in (None, ""):
            return broker_decimal(row[key])
    return Decimal("0")


def execution_fill_state(
    payload: dict[str, Any] | None,
    requested_quantity: Decimal,
) -> tuple[Decimal, Decimal, str]:
    """Return broker-confirmed fill, remainder, and attempt status.

    Kiwoom mock order responses can contain an immediate ``execution`` block,
    while the later execution query returns that block as the top-level row.
    Keep those shapes equivalent so the durable ledger never has to infer a
    fill from a paper intent.
    """
    response = payload if isinstance(payload, dict) else {}
    execution = response.get("execution") if isinstance(response.get("execution"), dict) else response
    filled = first_decimal(
        execution,
        "tot_cntr_qty",
        "tot_ccld_qty",
        "cntr_qty",
        "ccld_qty",
        "exec_qty",
        "filled_qty",
    )
    remaining_keys = ("ord_remnq", "ord_remn_qty", "remaining_qty", "remn_qty", "oso_qty")
    remaining_value = next(
        (broker_decimal(execution.get(key)) for key in remaining_keys if key in execution),
        None,
    )
    requested = max(Decimal("0"), broker_decimal(requested_quantity))
    remaining = (
        max(Decimal("0"), remaining_value)
        if remaining_value is not None
        else max(Decimal("0"), requested - filled)
    )
    if filled >= requested > 0:
        return filled, Decimal("0"), "FILLED"
    if filled > 0 and remaining == 0:
        return filled, Decimal("0"), "PARTIALLY_FILLED"
    if filled > 0:
        return filled, remaining, "PARTIAL"
    return Decimal("0"), requested, "SUBMITTED"


def merge_order_fill_state(
    order_fills: dict[str, Any] | None,
    order_no: str,
    confirmed_quantity: Decimal,
) -> tuple[dict[str, str], Decimal]:
    """Merge a cumulative per-order fill without double counting polls.

    A parent strategy intent may produce several broker order numbers after
    cancel/retry.  Re-reading the same execution must be idempotent, while a
    fill on a replacement order must be added to the earlier order's fill.
    """
    merged = {
        str(key): str(max(Decimal("0"), broker_decimal(value)))
        for key, value in (order_fills or {}).items()
        if str(key)
    }
    key = str(order_no or "").strip()
    if key:
        merged[key] = str(
            max(broker_decimal(merged.get(key)), broker_decimal(confirmed_quantity))
        )
    total = sum((broker_decimal(value) for value in merged.values()), Decimal("0"))
    return merged, total


def us_cash_balances(deposit: dict[str, Any]) -> dict[str, Decimal]:
    """Normalize the distinct USD cash balances returned by ``ust21110``.

    Kiwoom exposes the foreign-currency deposit, withdrawable amount, ledger
    amount, and orderable amount as separate fields.  They are not
    interchangeable: in particular ``fc_entra`` is the *current deposit*, not
    the account's original capital basis.  Keeping the fields separate avoids
    comparing an orderable balance with an equity value built from another
    cash definition.
    """
    usd_rows = [
        row
        for row in result_rows(deposit)
        if str(
            row.get("crnc_code")
            or row.get("crcy_cd")
            or row.get("crnc_cd")
            or row.get("currency")
            or "USD"
        ).upper()
        == "USD"
    ]

    def amount(*keys: str) -> Decimal:
        values = [first_decimal(row, *keys) for row in usd_rows]
        return max(values, default=Decimal("0"))

    deposit_balance = amount("fc_entra", "frcr_entr", "frcr_dncl_amt", "entr", "cash")
    orderable_cash = amount(
        "fc_ord_alowa",
        "ord_psbl_amt",
        "frcr_ord_psbl_amt",
        "ovrs_ord_psbl_amt",
    )
    if orderable_cash == 0:
        orderable_cash = deposit_balance
    return {
        "deposit_balance": deposit_balance,
        "withdrawable_cash": amount("fc_pymn_alowa"),
        "ledger_cash": amount("fc_booka"),
        "orderable_cash": orderable_cash,
        # Kiwoom's ust21110 keeps the KRW balance at the top level, separate
        # from the USD result_list.  A registered KRW-order service can use
        # this amount as the order deposit even when USD is zero.
        "krw_cash": first_decimal(
            deposit,
            "krw_pymn_alow_amt",
            "krw_entra",
            "krw_ord_set_amt",
        ),
    }


def us_cash_amount(deposit: dict[str, Any]) -> Decimal:
    """Return only the USD amount currently available for new orders."""
    return us_cash_balances(deposit)["orderable_cash"]


def us_starting_equity(deposit: dict[str, Any]) -> Decimal:
    """Return an explicit capital basis, never the current ``fc_entra``.

    This fallback exists for synthetic/test payloads.  Production callers pass
    the configured mock-account capital because Kiwoom ``ust21110`` does not
    expose an opening-equity field.
    """
    values = [first_decimal(row, "starting_equity") for row in result_rows(deposit)]
    return max((value for value in values if value > 0), default=Decimal("0"))


def _execution_side(row: dict[str, Any]) -> str:
    label = " ".join(
        str(row.get(key) or "")
        for key in (
            "io_tp_nm",
            "sll_buy_dvsn_nm",
            "ccld_dvsn_nm",
            "slby_tp_nm",
            "side",
            "order_side",
        )
    ).upper()
    if any(token in label for token in ("매도", "SELL", "SELLING")):
        return "SELL"
    if any(token in label for token in ("매수", "BUY", "BUYING")):
        return "BUY"
    code = str(
        row.get("sll_buy_dvsn_cd")
        or row.get("sll_buy_dvsn")
        or row.get("slby_tp")
        or row.get("slby_tp_cd")
        or ""
    ).strip().upper()
    if code in {"01", "1", "B", "BUY"}:
        return "BUY"
    if code in {"02", "2", "S", "SELL"}:
        return "SELL"
    return ""


def _execution_timestamp(
    row: dict[str, Any],
    reference: datetime | None = None,
) -> datetime:
    raw = "".join(
        character
        for character in str(
            row.get("cntr_tm")
            or row.get("cntr_time")
            or row.get("exec_time")
            or row.get("fill_time")
            or row.get("ord_tm")
            or row.get("ord_time")
            or row.get("trde_tm")
            or ""
        )
        if character.isdigit()
    )
    if len(raw) >= 14:
        try:
            return datetime.strptime(raw[:14], "%Y%m%d%H%M%S").replace(tzinfo=KST)
        except ValueError:
            pass
    if len(raw) >= 6:
        current = (reference or datetime.now(KST)).astimezone(KST)
        candidate = current.replace(
            hour=int(raw[-6:-4]),
            minute=int(raw[-4:-2]),
            second=int(raw[-2:]),
            microsecond=0,
        )
        # Kiwoom's overseas execution response often contains only HHMMSS.
        # During the KST midnight portion of the US session, a 23:56 fill is
        # from the previous calendar day.  Attaching today's date creates a
        # future event, so the current 00:xx balance point sorts before it and
        # the return chart appears frozen.
        if candidate > current + timedelta(minutes=5):
            candidate -= timedelta(days=1)
        return candidate
    return datetime.now(KST)


def us_execution_trades(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Normalize today's Kiwoom overseas fills and rebuild sell cost basis."""
    trades: list[dict[str, Any]] = []
    for row in result_rows(payload):
        side = _execution_side(row)
        quantity = first_decimal(row, "cntr_qty", "exec_qty", "filled_qty", "tot_cntr_qty", "ccld_qty", "ord_qty")
        price = first_decimal(row, "cntr_pric", "exec_pric", "fill_price", "cntr_uv", "ord_uv", "price")
        symbol = str(row.get("stk_cd") or row.get("symbol") or row.get("pdno") or row.get("ovrs_pdno") or "").strip().upper()
        if "/" in symbol:
            symbol = symbol.replace("/", ".")
        if not side or quantity <= 0 or price <= 0 or not symbol:
            continue
        order_no = str(row.get("ord_no") or row.get("odno") or row.get("order_no") or "").strip()
        commission = first_decimal(row, "trde_cmsn", "trade_commission", "commission", "fee", "cmsn")
        tax = first_decimal(row, "trde_tax", "tax")
        trades.append(
            {
                "account_id": "kiwoom-us-mock-broker",
                "broker_trade": True,
                "order_no": order_no,
                "time": _execution_timestamp(row).isoformat(),
                "side": side,
                "symbol": symbol,
                "name": str(row.get("stk_nm") or row.get("frgn_stk_nm") or row.get("name") or symbol),
                "qty": quantity,
                "price": price,
                "notional": quantity * price,
                "realized_pnl": None,
                "entry_price": None,
                "exit_price": price if side == "SELL" else None,
                "reason": f"키움 해외 모의계좌 체결{f' · 주문 {order_no}' if order_no else ''}",
                "commission": commission,
                "tax": tax,
            }
        )

    inventory: dict[str, dict[str, Decimal]] = {}
    chronological = sorted(
        trades,
        key=lambda row: (row["time"], 0 if row["side"] == "BUY" else 1, row.get("order_no") or ""),
    )
    for trade in chronological:
        symbol = str(trade["symbol"])
        quantity = Decimal(str(trade["qty"]))
        price = Decimal(str(trade["price"]))
        position = inventory.setdefault(symbol, {"quantity": Decimal("0"), "cost": Decimal("0"), "commission": Decimal("0")})
        if trade["side"] == "BUY":
            position["quantity"] += quantity
            position["cost"] += quantity * price
            position["commission"] += Decimal(str(trade["commission"]))
            continue
        if position["quantity"] <= 0 or position["quantity"] < quantity:
            continue
        average_entry = position["cost"] / position["quantity"]
        matched_cost = average_entry * quantity
        matched_buy_commission = position["commission"] * quantity / position["quantity"]
        cost_basis = matched_cost + matched_buy_commission
        exit_cost = Decimal(str(trade["commission"])) + Decimal(str(trade["tax"]))
        realized = quantity * price - cost_basis - exit_cost
        trade["entry_price"] = average_entry
        trade["entry_commission"] = matched_buy_commission
        trade["cost_basis"] = cost_basis
        trade["realized_pnl"] = realized
        trade["return_pct"] = realized / cost_basis * 100 if cost_basis else None
        position["quantity"] -= quantity
        position["cost"] -= matched_cost
        position["commission"] -= matched_buy_commission
    return sorted(trades, key=lambda row: row["time"], reverse=True)


def us_account_snapshot(
    client: KiwoomClient,
    *,
    include_trades: bool = True,
    starting_equity: Decimal | float | int | str | None = None,
) -> dict[str, Any]:
    deposit = client.us_deposit()
    balance = client.us_balance()
    positions = []
    for row in result_rows(balance):
        quantity = first_decimal(row, "rmnd_qty", "hldg_qty", "poss_qty", "qty")
        if quantity <= 0:
            continue
        current_price = first_decimal(row, "cur_prc", "curr_pric", "now_pric", "cur_uv")
        market_value = first_decimal(row, "evlt_amt", "evltv_amt", "eval_amt")
        if market_value == 0 and quantity and current_price:
            market_value = quantity * current_price
        positions.append(
            {
                "symbol": str(row.get("stk_cd") or row.get("symbol") or "").replace("/", "."),
                "name": str(
                    row.get("frgn_stk_nm")
                    or row.get("stk_nm")
                    or row.get("name")
                    or row.get("stk_cd")
                    or ""
                ),
                "exchange": normalize_exchange(str(row.get("stex_tp") or row.get("stex_nm") or "")),
                "quantity": quantity,
                "avg_price": first_decimal(
                    row,
                    "avg_prc",
                    "avg_buy_uv",
                    "pur_pric",
                    "buy_uv",
                    "avg_pur_pric",
                    "frgn_stk_book_uv",
                ),
                "current_price": current_price,
                "market_value": market_value,
                "unrealized_pnl": first_decimal(row, "evlt_pl", "pl_amt", "evltv_prft"),
                "return_pct": first_decimal(row, "pl_rt", "prft_rt", "evltv_prft_rt"),
            }
        )
    cash_balances = us_cash_balances(deposit)
    cash = cash_balances["orderable_cash"]
    capital_basis = broker_decimal(starting_equity)
    if capital_basis <= 0:
        capital_basis = us_starting_equity(deposit)
    position_value = broker_decimal(balance.get("tot_evlt_amt"))
    if position_value == 0:
        position_value = sum((row["market_value"] for row in positions), Decimal("0"))
    nonzero = any(
        value != 0
        for value in (
            cash,
            position_value,
            broker_decimal(balance.get("tot_prch_amt")),
            broker_decimal(deposit.get("krw_entra")),
        )
    )
    no_data = "해당조회내역이 없습니다" in str(balance.get("return_msg") or "") and (
        "해당조회내역이 없습니다" in str(deposit.get("return_msg") or "")
    )
    if include_trades:
        try:
            executions = client.us_executions()
            trades = us_execution_trades(executions)
        except Exception:
            trades = []
    else:
        trades = []
    realized_pnl = sum(
        (broker_decimal(trade.get("realized_pnl")) for trade in trades if trade.get("realized_pnl") is not None),
        Decimal("0"),
    )
    # ``tot_pl_amt`` is the aggregate P/L of the current balance, not an
    # account-wide cumulative realized result.  Sum the live position rows so
    # a stale header value cannot survive after every position is closed.
    unrealized_pnl = sum(
        (broker_decimal(position.get("unrealized_pnl")) for position in positions),
        Decimal("0"),
    )
    if capital_basis <= 0:
        component_cash = cash_balances["deposit_balance"] or cash
        capital_basis = max(
            Decimal("0"),
            component_cash + position_value - realized_pnl - unrealized_pnl,
        )
    equity = capital_basis + realized_pnl + unrealized_pnl
    total_pnl = realized_pnl + unrealized_pnl
    settlement_pending = equity - cash - position_value
    return {
        "ready": bool(positions or nonzero) and not no_data,
        "cash": cash,
        "orderable_cash": cash,
        "krw_cash": cash_balances["krw_cash"],
        "deposit_balance": cash_balances["deposit_balance"],
        "withdrawable_cash": cash_balances["withdrawable_cash"],
        "ledger_cash": cash_balances["ledger_cash"],
        "settlement_pending": settlement_pending,
        "settlement_pending_estimated": True,
        "equity": equity,
        "starting_equity": capital_basis,
        "position_value": position_value,
        "purchase_value": broker_decimal(balance.get("tot_prch_amt")),
        "unrealized_pnl": unrealized_pnl,
        "realized_pnl": realized_pnl,
        "total_pnl": total_pnl,
        "return_pct": total_pnl / capital_basis * 100 if capital_basis else Decimal("0"),
        "positions": positions,
        "trades": trades,
        "message": str(balance.get("return_msg") or deposit.get("return_msg") or ""),
    }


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


class KiwoomUSMockExecutor:
    """Mirror new US paper fills to one Kiwoom overseas mock account."""

    def __init__(
        self,
        database_url: str,
        client: KiwoomClient,
        settings: USExecutorSettings,
    ) -> str:
        if client.config.mode != "mock":
            raise PermissionError("Kiwoom US mock executor refuses non-mock credentials")
        if not client.config.live_trading_enabled:
            raise PermissionError("KIWOOM_LIVE_TRADING_ENABLED must be true in the US mock env file")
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
        self.exchange_cache: dict[str, str] = {}
        self.broker_positions: dict[str, dict[str, Any]] = {}
        self.broker_order_activity = False
        self.broker_open_order_numbers: set[str] = set()
        self.ensure_schema()

    def close(self) -> None:
        self.conn.close()

    def ensure_schema(self) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS kiwoom_us_mock_order_ledger (
                    id BIGSERIAL PRIMARY KEY,
                    paper_trade_id BIGINT NOT NULL UNIQUE,
                    account_id TEXT NOT NULL,
                    environment TEXT NOT NULL DEFAULT 'mock',
                    side TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    exchange TEXT NOT NULL,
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
                CREATE INDEX IF NOT EXISTS idx_kiwoom_us_mock_strategy_symbol
                ON kiwoom_us_mock_order_ledger(account_id, symbol, status, paper_trade_id)
                """
            )
            # Parent ledger rows represent one strategy intent.  Retried
            # broker orders must not overwrite the intent quantity or the
            # cumulative fill that has already been confirmed.
            cur.execute(
                "ALTER TABLE kiwoom_us_mock_order_ledger "
                "ADD COLUMN IF NOT EXISTS original_quantity NUMERIC(20,8)"
            )
            cur.execute(
                "ALTER TABLE kiwoom_us_mock_order_ledger "
                "ADD COLUMN IF NOT EXISTS filled_quantity NUMERIC(20,8) NOT NULL DEFAULT 0"
            )
            cur.execute(
                "ALTER TABLE kiwoom_us_mock_order_ledger "
                "ADD COLUMN IF NOT EXISTS remaining_quantity NUMERIC(20,8)"
            )
            cur.execute(
                "ALTER TABLE kiwoom_us_mock_order_ledger "
                "ADD COLUMN IF NOT EXISTS order_numbers JSONB NOT NULL DEFAULT '[]'::jsonb"
            )
            cur.execute(
                "ALTER TABLE kiwoom_us_mock_order_ledger "
                "ADD COLUMN IF NOT EXISTS order_fills JSONB NOT NULL DEFAULT '{}'::jsonb"
            )
            cur.execute(
                """UPDATE kiwoom_us_mock_order_ledger l
                   SET original_quantity=COALESCE(l.original_quantity,t.qty,l.quantity)
                   FROM paper_trades t
                   WHERE t.id=l.paper_trade_id AND l.original_quantity IS NULL"""
            )
            cur.execute(
                """UPDATE kiwoom_us_mock_order_ledger
                   SET original_quantity=COALESCE(original_quantity,quantity),
                       filled_quantity=CASE
                           WHEN status='FILLED' AND filled_quantity=0
                           THEN COALESCE(original_quantity,quantity)
                           ELSE filled_quantity
                       END,
                       remaining_quantity=CASE
                           WHEN status='FILLED' THEN 0
                           ELSE COALESCE(
                               remaining_quantity,
                               GREATEST(COALESCE(original_quantity,quantity)-filled_quantity,0)
                           )
                       END,
                       order_numbers=CASE
                           WHEN order_no IS NOT NULL
                                AND NOT (order_numbers ? order_no)
                           THEN order_numbers || jsonb_build_array(order_no)
                           ELSE order_numbers
                       END,
                       order_fills=CASE
                           WHEN order_no IS NOT NULL AND filled_quantity > 0
                                AND order_fills = '{}'::jsonb
                           THEN jsonb_build_object(order_no,filled_quantity)
                           ELSE order_fills
                       END"""
            )
            # A paper SELL books simulated P/L before Kiwoom accepts it.  A
            # terminal zero-fill must not survive as realized performance.
            cur.execute(
                """UPDATE paper_trades t
                   SET realized_pnl=NULL
                   FROM kiwoom_us_mock_order_ledger l
                   WHERE l.paper_trade_id=t.id
                     AND l.side='sell'
                     AND l.status IN ('BLOCKED','REJECTED','CANCELLED','EXPIRED')
                     AND l.filled_quantity=0
                     AND t.realized_pnl IS NOT NULL"""
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def _filled_ledger_rows(self) -> list[dict[str, Any]]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT account_id,side,symbol,exchange,
                       CASE
                           WHEN filled_quantity > 0 THEN filled_quantity
                           WHEN status='FILLED' THEN COALESCE(original_quantity,quantity)
                           ELSE 0
                       END AS effective_filled_quantity,
                       reference_price,status
                FROM kiwoom_us_mock_order_ledger
                WHERE account_id LIKE %s
                  AND (
                    status = ANY(%s)
                    OR filled_quantity > 0
                  )
                ORDER BY id
                """,
                (self.settings.account_prefix + "%", list(FILLED_STATUSES)),
            )
            rows = []
            for row in cur.fetchall():
                if broker_decimal(row[4]) <= 0:
                    continue
                rows.append(
                    {
                        "account_id": row[0],
                        "side": row[1],
                        "symbol": row[2],
                        "exchange": row[3],
                        "quantity": row[4],
                        "reference_price": row[5],
                        "status": row[6],
                    }
                )
            return rows
        finally:
            cur.close()

    def reconcile_paper_positions(self, broker_positions: list[dict[str, Any]]) -> int:
        """Make strategy positions agree with the broker's filled holdings.

        The paper engine writes an intent immediately, before the Kiwoom order
        is filled.  This pass repairs the durable position table from the
        broker snapshot. Pending orders remain in the order ledger and are
        never represented as holdings until Kiwoom confirms inventory.
        """
        # The broker snapshot is authoritative for US mock holdings.  The
        # strategy engine creates a paper_position as soon as it emits an
        # order intent, so an entry that later fills and is then sold can leave
        # a stale local row behind unless it is explicitly removed here.
        # Remove every local row absent from the broker snapshot; the paper
        # engine's active-order guard suppresses a duplicate entry while the
        # BUY is still pending.
        filled_rows = self._filled_ledger_rows()
        allocations = broker_position_allocations(broker_positions, filled_rows)
        cur = self.conn.cursor()
        reconciled = 0
        try:
            cur.execute(
                """
                SELECT account_id,symbol
                FROM paper_positions
                WHERE account_id LIKE %s
                """,
                (self.settings.account_prefix + "%",),
            )
            stale_keys: list[tuple[str, str]] = []
            for account_id, symbol in cur.fetchall():
                try:
                    key = (str(account_id), normalize_symbol(str(symbol or "")))
                except ValueError:
                    continue
                # In Kiwoom mock mode the broker snapshot *and the filled
                # ledger allocation* are authoritative.  Checking only the
                # symbol was too coarse when a manual BUY for one strategy
                # was still pending: another strategy could already hold the
                # same symbol at Kiwoom, so the pending row survived and the
                # pre-order reconciliation gate stopped the executor before
                # it could submit the intent.  Remove only rows that have no
                # broker-confirmed allocation for this exact account/symbol;
                # pending paper intents remain in paper_trades and are picked
                # up by pending_trades() in the same cycle.
                if key not in allocations:
                    stale_keys.append(key)
            for account_id, symbol in stale_keys:
                cur.execute(
                    "DELETE FROM paper_positions WHERE account_id=%s AND symbol=%s",
                    (account_id, symbol),
                )
                reconciled += cur.rowcount

            for (account_id, canonical_symbol), allocation in allocations.items():
                symbol = str(allocation["symbol"] or canonical_symbol.replace("/", "."))
                cur.execute(
                    """
                    SELECT qty,avg_entry,highest_price,opened_at,strategy_snapshot
                    FROM paper_positions
                    WHERE account_id=%s AND symbol=%s
                    """,
                    (account_id, symbol),
                )
                existing = cur.fetchone()
                current_avg = broker_decimal(existing[1]) if existing else Decimal("0")
                current_high = broker_decimal(existing[2]) if existing else Decimal("0")
                opened_at = existing[3] if existing else None
                snapshot = existing[4] if existing and isinstance(existing[4], dict) else {}
                if opened_at is None:
                    cur.execute(
                        """
                        SELECT ts,strategy_snapshot
                        FROM paper_trades
                        WHERE account_id=%s AND symbol=%s AND side='BUY'
                        ORDER BY ts ASC,id ASC LIMIT 1
                        """,
                        (account_id, symbol),
                    )
                    first_buy = cur.fetchone()
                    if first_buy:
                        opened_at = first_buy[0]
                        if not snapshot and isinstance(first_buy[1], dict):
                            snapshot = first_buy[1]
                if opened_at is None:
                    opened_at = datetime.now(KST)
                avg_price = broker_decimal(allocation.get("avg_price")) or current_avg
                highest_price = reconciled_position_highest_price(
                    current_high,
                    current_avg,
                    avg_price,
                    broker_decimal(allocation.get("highest_price")),
                    previously_reconciled=bool(snapshot.get("broker_reconciled")),
                )
                snapshot = {
                    **snapshot,
                    "broker_reconciled": True,
                    "broker_reconciled_at": datetime.now(KST).isoformat(),
                    "broker_quantity": str(allocation["quantity"]),
                    "broker_avg_price": str(avg_price),
                }
                cur.execute(
                    """
                    INSERT INTO paper_positions
                        (account_id,symbol,exchange,qty,avg_entry,highest_price,opened_at,updated_at,strategy_snapshot)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,NOW(),%s::jsonb)
                    ON CONFLICT (account_id,symbol) DO UPDATE SET
                        exchange=EXCLUDED.exchange,
                        qty=EXCLUDED.qty,
                        avg_entry=EXCLUDED.avg_entry,
                        highest_price=EXCLUDED.highest_price,
                        opened_at=LEAST(paper_positions.opened_at,EXCLUDED.opened_at),
                        updated_at=NOW(),
                        strategy_snapshot=paper_positions.strategy_snapshot || EXCLUDED.strategy_snapshot
                    """,
                    (
                        account_id,
                        symbol,
                        allocation.get("exchange") or "ND",
                        allocation["quantity"],
                        avg_price,
                        highest_price,
                        opened_at,
                        json.dumps(snapshot, ensure_ascii=False, default=str),
                    ),
                )
                reconciled += 1
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()
        return reconciled

    def cumulative_realized_pnl(self) -> Decimal:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT side,symbol,COALESCE(original_quantity,quantity),
                          filled_quantity,reference_price,status,response
                   FROM kiwoom_us_mock_order_ledger
                   WHERE status IN ('FILLED','PARTIAL','PARTIALLY_FILLED')
                      OR filled_quantity > 0
                   ORDER BY created_at,id"""
            )
            rows = [
                {
                    "side": row[0],
                    "symbol": row[1],
                    "original_quantity": row[2],
                    "filled_quantity": row[3],
                    "reference_price": row[4],
                    "status": row[5],
                    "response": row[6] if isinstance(row[6], dict) else {},
                }
                for row in cur.fetchall()
            ]
            return broker_ledger_realized_pnl(rows)
        finally:
            cur.close()
            self.conn.commit()

    def reconcile_paper_account_cash(
        self,
        broker_cash: Decimal,
        broker_equity: Decimal,
        broker_positions: list[dict[str, Any]],
    ) -> int:
        """Synchronize strategy buying power with the Kiwoom mock account."""
        filled_rows = self._filled_ledger_rows()
        position_allocations = broker_position_allocations(broker_positions, filled_rows)
        position_values: dict[str, Decimal] = {}
        for (account_id, _symbol), allocation in position_allocations.items():
            quantity = broker_decimal(allocation.get("quantity"))
            price = (
                broker_decimal(allocation.get("current_price"))
                or broker_decimal(allocation.get("avg_price"))
            )
            position_values[account_id] = (
                position_values.get(account_id, Decimal("0")) + quantity * price
            )

        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT account_id,starting_cash,cash
                FROM paper_accounts
                WHERE account_id LIKE %s
                ORDER BY account_id
                FOR UPDATE
                """,
                (self.settings.account_prefix + "%",),
            )
            account_rows = cur.fetchall()
            starting_equities = {
                str(row[0]): broker_decimal(row[1])
                for row in account_rows
            }
            cur.execute(
                """
                SELECT account_id,COALESCE(SUM(
                           GREATEST(COALESCE(remaining_quantity,quantity),0) * reference_price
                       ),0)
                FROM kiwoom_us_mock_order_ledger
                WHERE account_id LIKE %s
                  AND side='buy'
                  AND created_at >= %s
                  AND status = ANY(%s)
                GROUP BY account_id
                """,
                (
                    self.settings.account_prefix + "%",
                    us_market_day_start(),
                    list(ACTIVE_STATUSES),
                ),
            )
            pending_buys = {
                str(account_id): broker_decimal(notional)
                for account_id, notional in cur.fetchall()
            }
            allocations = strategy_cash_allocations(
                broker_cash,
                broker_equity,
                starting_equities,
                position_values,
                pending_buys,
            )
            reconciled = 0
            for account_id, _starting_cash, existing_cash in account_rows:
                target_cash = allocations.get(str(account_id))
                if target_cash is None:
                    continue
                target_cash = target_cash.quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
                # Sub-dollar mark-to-market noise should not rewrite all four
                # strategy rows on every polling cycle.
                if abs(target_cash - broker_decimal(existing_cash)) < Decimal("1.00"):
                    continue
                cur.execute(
                    """
                    UPDATE paper_accounts
                    SET cash=%s,updated_at=NOW()
                    WHERE account_id=%s
                    """,
                    (target_cash, account_id),
                )
                reconciled += cur.rowcount
            self.conn.commit()
            return reconciled
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def position_reconciliation_mismatches(
        self,
        broker_positions: list[dict[str, Any]],
    ) -> list[dict[str, str]]:
        """Return exact quantity differences between Kiwoom and strategy rows."""
        broker: dict[str, Decimal] = {}
        for position in broker_positions:
            try:
                symbol = normalize_symbol(str(position.get("symbol") or ""))
            except ValueError:
                continue
            broker[symbol] = broker.get(symbol, Decimal("0")) + broker_decimal(position.get("quantity"))

        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT symbol,COALESCE(SUM(qty),0)
                   FROM paper_positions
                   WHERE account_id LIKE %s
                   GROUP BY symbol""",
                (self.settings.account_prefix + "%",),
            )
            local: dict[str, Decimal] = {}
            for symbol, quantity in cur.fetchall():
                try:
                    normalized = normalize_symbol(str(symbol or ""))
                except ValueError:
                    continue
                local[normalized] = local.get(normalized, Decimal("0")) + broker_decimal(quantity)
        finally:
            cur.close()
            self.conn.commit()

        mismatches = []
        for symbol in sorted(set(broker) | set(local)):
            broker_qty = broker.get(symbol, Decimal("0"))
            local_qty = local.get(symbol, Decimal("0"))
            if broker_qty == local_qty:
                continue
            mismatches.append(
                {
                    "symbol": symbol.replace("/", "."),
                    "broker_quantity": str(broker_qty),
                    "ledger_quantity": str(local_qty),
                    "difference": str(local_qty - broker_qty),
                }
            )
        return mismatches

    def pending_trades(self) -> list[USPaperTrade]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT t.id,t.account_id,t.ts,t.side,t.symbol,t.exchange,t.qty,t.price,t.reason,
                       t.strategy_snapshot
                FROM paper_trades t
                JOIN paper_accounts a ON a.account_id=t.account_id
                LEFT JOIN kiwoom_us_mock_order_ledger k ON k.paper_trade_id=t.id
                WHERE a.market='US'
                  AND t.account_id LIKE %s
                  AND t.id > %s
                  AND t.ts >= %s
                  AND k.paper_trade_id IS NULL
                -- Manual intents are serviced before strategy-generated
                -- intents so the web request's pause window can complete
                -- deterministically.
                ORDER BY CASE
                           WHEN t.reason ILIKE 'manual-%%'
                             OR t.strategy_snapshot->>'manual' = 'true'
                           THEN 0 ELSE 1 END,
                         t.id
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
                USPaperTrade(
                    paper_trade_id=int(row[0]),
                    account_id=str(row[1]),
                    timestamp=row[2],
                    side=str(row[3]).upper(),
                    symbol=str(row[4]).upper(),
                    exchange=str(row[5] or ""),
                    quantity=Decimal(str(row[6])),
                    reference_price=Decimal(str(row[7])),
                    reason=str(row[8] or ""),
                    strategy_snapshot=row[9] if isinstance(row[9], dict) else {},
                )
                for row in cur.fetchall()
            ]
        finally:
            cur.close()
            # End read-only polling transactions too, otherwise their
            # AccessShareLock can block dashboard schema startup/migrations.
            self.conn.commit()

    def process_once(
        self,
        broker_positions: list[dict[str, Any]] | None = None,
        *,
        order_state_reconciled: bool = False,
    ) -> dict[str, int]:
        if broker_positions is not None:
            self.broker_positions = {}
            for position in broker_positions:
                try:
                    self.broker_positions[normalize_symbol(str(position.get("symbol") or ""))] = position
                except ValueError:
                    continue
        counts = {
            "submitted": 0,
            "filled": 0,
            "partial": 0,
            "partially_filled": 0,
            "rejected": 0,
            "blocked": 0,
            "unknown": 0,
        }
        if not order_state_reconciled:
            execution_order_numbers = self.reconcile_executions()
            self.reconcile_broker_order_states(execution_order_numbers)
        retry_counts = self.retry_stale_limit_orders()
        for key, value in retry_counts.items():
            counts[key] += value
        for trade in self.pending_trades():
            status = self.submit(trade).lower()
            if status in counts:
                counts[status] += 1
        return counts

    def retry_stale_limit_orders(self) -> dict[str, int]:
        """Cancel aged limit orders and re-submit them at the latest tick.

        The paper engine records an order intent once, so retrying must reuse
        its ledger row rather than create a second paper trade.  A bounded
        retry count prevents an illiquid symbol from generating an endless
        stream of orders while still making normal limit orders responsive.
        """
        counts = {
            "submitted": 0,
            "filled": 0,
            "partial": 0,
            "partially_filled": 0,
            "rejected": 0,
            "blocked": 0,
            "unknown": 0,
        }
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT paper_trade_id,account_id,side,symbol,exchange,quantity,
                          COALESCE(original_quantity,quantity),filled_quantity,
                          COALESCE(remaining_quantity,quantity),
                          reference_price,reason,request,response,status,order_no
                   FROM kiwoom_us_mock_order_ledger
                   WHERE side IN ('buy','sell')
                     AND status IN ('SUBMITTED','PARTIAL')
                     AND created_at >= %s
                     AND request->>'order_type' = 'limit'
                     AND submitted_at IS NOT NULL
                     AND submitted_at < NOW() - (%s * INTERVAL '1 second')
                   ORDER BY submitted_at
                   LIMIT 100""",
                (us_market_day_start(), self.settings.limit_order_timeout_seconds),
            )
            stale_rows = cur.fetchall()
        finally:
            cur.close()

        for row in stale_rows:
            (
                paper_trade_id,
                _account_id,
                side,
                symbol,
                exchange,
                quantity,
                original_quantity,
                filled_quantity,
                remaining_quantity,
                reference_price,
                _reason,
                request,
                _response,
                _status,
                order_no,
            ) = row
            request = request if isinstance(request, dict) else {}
            retry_count = int(request.get("retry_count") or 0)
            remaining = max(
                Decimal("0"),
                broker_decimal(remaining_quantity)
                or (broker_decimal(original_quantity) - broker_decimal(filled_quantity)),
            )
            if not order_no:
                # A submitted order without a broker order number cannot be
                # cancelled safely. Keep it visible for reconciliation rather
                # than marking it expired and allowing the next cycle to
                # create a duplicate intent.
                self._update(
                    int(paper_trade_id),
                    str(_status),
                    error="stale limit order has no broker order number; awaiting reconciliation",
                )
                continue
            try:
                self.broker_order_activity = True
                response = self.client.us_cancel_order(str(order_no), str(symbol), str(exchange))
            except Exception as exc:
                # Keep the broker reservation active until cancellation is
                # confirmed.  The next pass can retry the cancel safely.
                self._update(int(paper_trade_id), str(_status), error=safe_error(exc, self.client.config))
                continue
            self._update(int(paper_trade_id), "CANCELLED", response=response)
            if retry_count >= self.settings.limit_order_max_retries:
                self._update(
                    int(paper_trade_id),
                    "EXPIRED",
                    response=response,
                    error=(
                        f"limit order timeout after {retry_count} retries "
                        f"({self.settings.limit_order_timeout_seconds:.0f}s); broker cancellation confirmed"
                    ),
                )
                continue
            trade = self.trade_by_id(int(paper_trade_id))
            if trade is None:
                continue
            if remaining <= 0:
                continue
            latest_price = self.latest_tick_price(str(symbol), Decimal(str(reference_price)))
            retry_request = {
                **request,
                "retry_count": retry_count + 1,
                "replaces_order_no": str(order_no),
                "original_quantity": str(original_quantity),
                "filled_before_attempt": str(filled_quantity),
                "current_quantity": str(remaining),
                "order_type": "limit",
                "limit_price": f"{latest_price:.2f}",
            }
            retry_trade = build_limit_retry_trade(
                trade,
                remaining,
                latest_price,
                str(exchange),
            )
            self.reset_ledger_for_retry(int(paper_trade_id), retry_request, latest_price, remaining)
            try:
                status = self.submit(
                    retry_trade,
                    reuse_ledger=True,
                    retry_count=retry_count + 1,
                    replaces_order_no=str(order_no),
                ).lower()
            except Exception as exc:
                # At this point the previous order cancellation is confirmed
                # and the replacement has not reached the broker request (the
                # broker call is handled inside submit).  Close the local
                # intent instead of leaving an unrecoverable PENDING row.
                self._update(
                    int(paper_trade_id),
                    "REJECTED",
                    error=f"replacement preflight failed: {safe_error(exc, self.client.config)}",
                )
                status = "rejected"
            if status in counts:
                counts[status] += 1
        return counts

    def trade_by_id(self, paper_trade_id: int) -> USPaperTrade | None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT t.id,t.account_id,t.ts,t.side,t.symbol,t.exchange,t.qty,t.price,
                          t.reason,t.strategy_snapshot
                   FROM paper_trades t WHERE t.id=%s""",
                (paper_trade_id,),
            )
            row = cur.fetchone()
            if row is None:
                return None
            return USPaperTrade(
                paper_trade_id=int(row[0]),
                account_id=str(row[1]),
                timestamp=row[2],
                side=str(row[3]).upper(),
                symbol=str(row[4]).upper(),
                exchange=str(row[5] or ""),
                quantity=Decimal(str(row[6])),
                reference_price=Decimal(str(row[7])),
                reason=str(row[8] or ""),
                strategy_snapshot=row[9] if isinstance(row[9], dict) else {},
            )
        finally:
            cur.close()

    @staticmethod
    def remaining_order_quantity(row: tuple[Any, ...]) -> Decimal:
        """Read the broker-reported remainder for a partially filled order."""
        quantity = Decimal(str(row[5] or 0))
        response = row[9] if isinstance(row[9], dict) else {}
        execution = response.get("execution") if isinstance(response.get("execution"), dict) else response
        for key in ("ord_remnq", "ord_remn_qty", "remaining_qty", "remn_qty"):
            value = broker_decimal(execution.get(key))
            if value >= 0 and key in execution:
                return value
        if str(row[10] or "").upper() == "PARTIAL":
            filled = broker_decimal(
                execution.get("cntr_qty")
                or execution.get("filled_qty")
                or execution.get("tot_cntr_qty")
            )
            return max(Decimal("0"), quantity - filled)
        return quantity

    def latest_tick_price(self, symbol: str, fallback: Decimal) -> Decimal:
        cur = self.conn.cursor()
        try:
            cur.execute(
                "SELECT price FROM ticks WHERE symbol=%s ORDER BY ts DESC LIMIT 1",
                (str(symbol).replace("/", ".").upper(),),
            )
            row = cur.fetchone()
            price = Decimal(str(row[0])) if row and row[0] is not None else fallback
            return price if price > 0 else fallback
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return fallback
        finally:
            cur.close()

    def submit(
        self,
        trade: USPaperTrade,
        *,
        reuse_ledger: bool = False,
        retry_count: int = 0,
        replaces_order_no: str = "",
    ) -> str:
        symbol = normalize_symbol(trade.symbol)
        quantity = integer_quantity(trade.quantity)
        side = trade.side.lower()
        if side not in {"buy", "sell"}:
            raise ValueError(f"unsupported side: {trade.side}")
        if trade.reference_price <= 0:
            raise ValueError(f"invalid reference price: {trade.reference_price}")
        notional = trade.reference_price * quantity
        try:
            exchange = self.resolve_exchange(trade)
        except ValueError as exc:
            # The paper universe can contain a stale/unsupported ticker that
            # is still present in the quote cache.  Do not abort the whole
            # executor loop (and thereby strand unrelated manual orders) on
            # Kiwoom's definitive 1903 "symbol not found" response.  Record
            # a terminal blocked row so the same bad intent is not retried on
            # every polling cycle.  Transient/rate-limit errors continue to
            # propagate and remain retryable.
            detail = safe_error(exc, self.client.config)
            if "1903" not in detail and "종목 정보가 없습니다" not in detail:
                raise
            exchange = normalize_exchange(trade.exchange) or "NA"
            request = {
                "paper_trade_id": trade.paper_trade_id,
                "account_id": trade.account_id,
                "side": side,
                "symbol": symbol,
                "exchange": exchange,
                "quantity": quantity,
                "original_quantity": str(quantity),
                "current_quantity": quantity,
                "filled_before_attempt": "0",
                "order_type": "limit",
                "limit_price": f"{trade.reference_price:.2f}",
            }
            if self._reserve(
                trade,
                symbol,
                exchange,
                quantity,
                notional,
                request,
            ):
                self._update(trade.paper_trade_id, "BLOCKED", error=detail)
                return "BLOCKED"
            return "DUPLICATE"
        protective_exit = side == "sell" and self._is_protective_exit(trade.reason)
        original_quantity = Decimal(quantity)
        filled_before_attempt = Decimal("0")
        if reuse_ledger:
            cur = self.conn.cursor()
            try:
                cur.execute(
                    """SELECT COALESCE(original_quantity,quantity),filled_quantity
                       FROM kiwoom_us_mock_order_ledger
                       WHERE paper_trade_id=%s""",
                    (trade.paper_trade_id,),
                )
                progress = cur.fetchone()
                if progress:
                    original_quantity = broker_decimal(progress[0]) or Decimal(quantity)
                    filled_before_attempt = broker_decimal(progress[1])
            finally:
                cur.close()
        request = {
            "paper_trade_id": trade.paper_trade_id,
            "account_id": trade.account_id,
            "side": side,
            "symbol": symbol,
            "exchange": exchange,
            "quantity": quantity,
            "original_quantity": str(original_quantity),
            "current_quantity": quantity,
            "filled_before_attempt": str(filled_before_attempt),
            "order_type": "market" if protective_exit else "limit",
            "limit_price": "" if protective_exit else f"{trade.reference_price:.2f}",
        }
        if reuse_ledger:
            request.update(
                retry_count=retry_count,
                replaces_order_no=replaces_order_no,
            )
        if not self._reserve(trade, symbol, exchange, quantity, notional, request, reuse_ledger=reuse_ledger):
            return "DUPLICATE"
        if protective_exit:
            # A take-profit limit can remain open while the price falls through
            # the stop.  Cancel that stale child order before sending the
            # protective exit; otherwise the ledger quite correctly reports no
            # inventory left for the stop, even though the broker still holds
            # the shares.
            self._cancel_stale_exit_orders(trade, symbol, exchange)
        blocked_reason = self._blocked_reason(trade, symbol, exchange, quantity, notional)
        if blocked_reason:
            self._update(trade.paper_trade_id, "BLOCKED", error=blocked_reason)
            return "BLOCKED"
        try:
            self.broker_order_activity = True
            response = self.client.us_order(
                side,
                symbol,
                quantity,
                # Protective exits must not wait behind a stale limit.  The
                # Kiwoom market-order path is used for stop-loss, trailing,
                # protect-stop, and mandatory liquidation signals; ordinary
                # strategy/manual sells retain their reference-price limit.
                price="" if protective_exit else f"{trade.reference_price:.2f}",
                exchange=exchange,
                market=protective_exit,
            )
            order_no = extract_order_no(response)
            if not order_no:
                raise RuntimeError("Kiwoom US order response did not include an order number")
            final_status = self._update(
                trade.paper_trade_id,
                "SUBMITTED",
                response=response,
                order_no=order_no,
                submitted=True,
            )
            return final_status
        except requests.RequestException as exc:
            self._update(trade.paper_trade_id, "UNKNOWN", error=safe_error(exc, self.client.config))
            return "UNKNOWN"
        except Exception as exc:
            self._update(trade.paper_trade_id, "REJECTED", error=safe_error(exc, self.client.config))
            return "REJECTED"

    def reset_ledger_for_retry(
        self,
        paper_trade_id: int,
        request: dict[str, Any],
        reference_price: Decimal,
        quantity: Decimal,
    ) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """UPDATE kiwoom_us_mock_order_ledger
                   SET status='PENDING', order_no=NULL, reference_price=%s,
                       requested_notional=%s, remaining_quantity=%s,
                       request=%s::jsonb,
                       response='{}'::jsonb, error=NULL, submitted_at=NULL,
                       updated_at=NOW()
                   WHERE paper_trade_id=%s""",
                (
                    reference_price,
                    reference_price * quantity,
                    quantity,
                    json.dumps(request, ensure_ascii=False, default=str),
                    paper_trade_id,
                ),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    @staticmethod
    def _is_protective_exit(reason: str) -> bool:
        value = str(reason or "").lower()
        # Manual liquidation must not sit behind a stale limit order.  Treat
        # it like every other risk exit so the broker receives a market order
        # and any older SELL reservation is cancelled first.
        return any(token in value for token in ("stop-loss", "protect-stop", "trailing-stop", "mandatory", "manual-close"))

    def _cancel_stale_exit_orders(self, trade: USPaperTrade, symbol: str, exchange: str) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT paper_trade_id,order_no,reason
                FROM kiwoom_us_mock_order_ledger
                WHERE account_id=%s AND symbol=%s AND exchange=%s
                  AND side='sell' AND status IN ('SUBMITTED','PARTIAL')
                  AND created_at >= %s
                  AND paper_trade_id <> %s AND order_no IS NOT NULL
                ORDER BY id
                """,
                (trade.account_id, symbol, exchange, us_market_day_start(), trade.paper_trade_id),
            )
            # A protective market exit supersedes every older sell intent for
            # this strategy/symbol.  Leaving any submitted limit SELL alive
            # would reserve the inventory and make the stop appear blocked.
            stale = list(cur.fetchall())
        finally:
            cur.close()
        for paper_trade_id, order_no, _reason in stale:
            try:
                self.broker_order_activity = True
                response = self.client.us_cancel_order(str(order_no), symbol, exchange)
            except Exception as exc:
                # Keep the original order active if cancellation did not reach
                # Kiwoom; the inventory guard will block the replacement.
                self._update(int(paper_trade_id), "SUBMITTED", error=safe_error(exc, self.client.config))
                continue
            self._update(int(paper_trade_id), "CANCELLED", response=response)

    def resolve_exchange(self, trade: USPaperTrade) -> str:
        symbol = normalize_symbol(trade.symbol)
        override = US_EXCHANGE_OVERRIDES.get(symbol)
        if override:
            self.exchange_cache[trade.symbol] = override
            return override
        # A freshly reconciled/manual paper trade can carry a generic exchange
        # column even when its preserved entry snapshot has the broker-resolved
        # venue.  Prefer that durable metadata over a cache value populated by
        # an earlier rejected attempt.
        candidates = (
            trade.strategy_snapshot.get("broker_exchange"),
            trade.strategy_snapshot.get("stex_tp"),
            trade.strategy_snapshot.get("exchange_code"),
            # Paper candidates store the resolved Kiwoom exchange under
            # ``exchange``.  Omitting it forced valid NYSE symbols such as
            # NOW, GDDY, and XYZ through the ND/NY/NA quote probe, where a
            # transient or unsupported probe result could reject every exit.
            trade.strategy_snapshot.get("exchange"),
        )
        for value in candidates:
            exchange = normalize_exchange(str(value or ""))
            if exchange:
                self.exchange_cache[trade.symbol] = exchange
                return exchange
        if trade.symbol in self.exchange_cache:
            return self.exchange_cache[trade.symbol]
        exchange = normalize_exchange(trade.exchange)
        if exchange:
            self.exchange_cache[trade.symbol] = exchange
            return exchange
        last_error: Exception | None = None
        errors: list[Exception] = []
        for exchange in ("ND", "NY", "NA"):
            try:
                self.client.us_quote(symbol, exchange)
                self.exchange_cache[trade.symbol] = exchange
                return exchange
            except Exception as exc:
                last_error = exc
                errors.append(exc)
        # Preserve a definitive 1903 symbol-missing response when every
        # venue probe says the instrument does not exist.  If one of the
        # probes was rate-limited or otherwise transient, keep that error
        # retryable instead of permanently blocking a valid ticker.
        if errors and all(
            "1903" in str(error) or "종목 정보가 없습니다" in str(error)
            for error in errors
        ):
            last_error = errors[-1]
        raise ValueError(
            f"unable to resolve US exchange for {trade.symbol}: "
            f"{safe_error(last_error or RuntimeError('no exchange'), self.client.config)}"
        )

    def _reserve(
        self,
        trade: USPaperTrade,
        symbol: str,
        exchange: str,
        quantity: int,
        notional: Decimal,
        request: dict[str, Any],
        *,
        reuse_ledger: bool = False,
    ) -> bool:
        cur = self.conn.cursor()
        try:
            if reuse_ledger:
                cur.execute(
                    """UPDATE kiwoom_us_mock_order_ledger
                       SET status='PENDING', order_no=NULL, symbol=%s, exchange=%s,
                           reference_price=%s, requested_notional=%s,
                           remaining_quantity=%s,
                           request=%s::jsonb, response='{}'::jsonb, error=NULL,
                           updated_at=NOW()
                       WHERE paper_trade_id=%s AND status='PENDING'""",
                    (
                        symbol,
                        exchange,
                        trade.reference_price,
                        notional,
                        quantity,
                        json.dumps(request, ensure_ascii=False),
                        trade.paper_trade_id,
                    ),
                )
                reused = cur.rowcount == 1
                self.conn.commit()
                return reused
            cur.execute(
                """
                INSERT INTO kiwoom_us_mock_order_ledger
                    (paper_trade_id,account_id,side,symbol,exchange,quantity,reference_price,
                     requested_notional,status,reason,request,original_quantity,
                     filled_quantity,remaining_quantity)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'PENDING',%s,%s::jsonb,%s,0,%s)
                ON CONFLICT(paper_trade_id) DO NOTHING
                """,
                (
                    trade.paper_trade_id,
                    trade.account_id,
                    trade.side.lower(),
                    symbol,
                    exchange,
                    quantity,
                    trade.reference_price,
                    notional,
                    trade.reason,
                    json.dumps(request, ensure_ascii=False),
                    quantity,
                    quantity,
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
        trade: USPaperTrade,
        symbol: str,
        exchange: str,
        quantity: int,
        notional: Decimal,
    ) -> str:
        # A user-initiated concentrated order is explicitly requested and is
        # already serialized by the manual engine-pause window.  Do not reject
        # it solely because it is a little larger than the strategy slice;
        # daily/account limits still apply below.
        manual_intent = bool(trade.strategy_snapshot.get("manual")) or trade.reason.lower().startswith("manual-")
        protective_exit = trade.side.lower() == "sell" and self._is_protective_exit(trade.reason)
        if not (manual_intent or protective_exit) and notional > self.settings.max_order_notional:
            return f"order notional exceeds {self.settings.max_order_notional}"
        cur = self.conn.cursor()
        try:
            start = us_market_day_start()
            cur.execute(
                """
                SELECT COUNT(*),COALESCE(SUM(requested_notional),0)
                FROM kiwoom_us_mock_order_ledger
                WHERE created_at >= %s AND status = ANY(%s) AND paper_trade_id <> %s
                """,
                (start, list(ACTIVE_STATUSES), trade.paper_trade_id),
            )
            count, total = cur.fetchone()
            if int(count) >= self.settings.max_orders_per_day:
                return "daily order count limit reached"
            if (
                self.settings.max_daily_notional > 0
                and Decimal(str(total or 0)) + notional > self.settings.max_daily_notional
            ):
                return "daily order notional limit reached"
            if trade.side.lower() == "sell":
                cur.execute(
                    """
                    SELECT COALESCE(SUM(
                        CASE WHEN side='buy' THEN 1 ELSE -1 END *
                        CASE
                            WHEN filled_quantity > 0 THEN filled_quantity
                            WHEN status='FILLED' THEN COALESCE(original_quantity,quantity)
                            ELSE 0
                        END
                    ),0)
                    FROM kiwoom_us_mock_order_ledger
                    WHERE account_id=%s AND symbol=%s AND exchange=%s
                      AND (
                          status IN ('FILLED','PARTIALLY_FILLED')
                          OR (status IN ('SUBMITTED','PARTIAL') AND created_at >= %s)
                      )
                      AND paper_trade_id <> %s
                    """,
                    (
                        trade.account_id,
                        symbol,
                        exchange,
                        start,
                        trade.paper_trade_id,
                    ),
                )
                available = Decimal(str(cur.fetchone()[0] or 0))
                # A previously submitted paper SELL may not have filled.  The
                # local position helps attribute the strategy quantity, but
                # it is created before a BUY fill is confirmed and therefore
                # can never override the broker account's visible inventory.
                cur.execute(
                    "SELECT COALESCE(qty,0) FROM paper_positions WHERE account_id=%s AND symbol=%s",
                    (trade.account_id, trade.symbol.replace("/", ".")),
                )
                position_row = cur.fetchone()
                if position_row:
                    paper_available = Decimal(str(position_row[0] or 0))
                else:
                    paper_available = Decimal("0")
                broker_position = self.broker_positions.get(normalize_symbol(symbol))
                if broker_position:
                    broker_available = broker_decimal(broker_position.get("quantity"))
                else:
                    broker_available = Decimal("0")
                cur.execute(
                    """
                    SELECT COALESCE(SUM(COALESCE(remaining_quantity,quantity)),0)
                    FROM kiwoom_us_mock_order_ledger
                    WHERE account_id=%s AND symbol=%s AND exchange=%s
                      AND side='sell' AND status IN ('SUBMITTED','PARTIAL')
                      AND created_at >= %s
                      AND paper_trade_id <> %s
                    """,
                    (trade.account_id, symbol, exchange, start, trade.paper_trade_id),
                )
                pending_sell_qty = Decimal(str(cur.fetchone()[0] or 0))
                cur.execute(
                    """
                    SELECT COALESCE(SUM(COALESCE(remaining_quantity,quantity)),0)
                    FROM kiwoom_us_mock_order_ledger
                    WHERE symbol=%s AND exchange=%s
                      AND side='sell' AND status IN ('SUBMITTED','PARTIAL')
                      AND created_at >= %s
                      AND paper_trade_id <> %s
                    """,
                    (symbol, exchange, start, trade.paper_trade_id),
                )
                broker_pending_sell_qty = Decimal(str(cur.fetchone()[0] or 0))
                available = broker_capped_sellable_quantity(
                    available,
                    paper_available,
                    pending_sell_qty,
                    broker_available,
                    broker_pending_sell_qty,
                    broker_authoritative=manual_intent and protective_exit,
                )
                if Decimal(quantity) > available:
                    return (
                        f"broker inventory not yet sellable: requested {quantity}, "
                        f"strategy available {available}, broker visible {broker_available}"
                    )
            return ""
        finally:
            cur.close()

    def reconcile_executions(self) -> set[str]:
        try:
            response = self.client.us_executions()
        except Exception:
            return set()
        rows = result_rows(response)
        if not rows:
            return set()
        seen_order_numbers: set[str] = set()
        cur = self.conn.cursor()
        try:
            for row in rows:
                order_no = str(row.get("ord_no") or row.get("odno") or row.get("order_no") or "").strip()
                if not order_no:
                    continue
                normalized_order_no = order_no.lstrip("0") or "0"
                seen_order_numbers.add(normalized_order_no)
                # Kiwoom reuses overseas order numbers on later trading days.
                # Match both the current order number and every retry number
                # retained by the parent intent, then update only the newest
                # current-session row.
                cur.execute(
                    """SELECT id,COALESCE(original_quantity,quantity),filled_quantity,
                              request,response,status,order_numbers,order_fills
                       FROM kiwoom_us_mock_order_ledger
                       WHERE created_at >= %s
                         AND (order_no=%s OR order_numbers ? %s)
                       ORDER BY id DESC LIMIT 1""",
                    (us_market_day_start(), order_no, order_no),
                )
                found = cur.fetchone()
                if not found:
                    continue
                (
                    ledger_id,
                    original_raw,
                    existing_filled_raw,
                    request_data,
                    existing_response,
                    existing_status,
                    order_numbers,
                    order_fills,
                ) = found
                request_data = request_data if isinstance(request_data, dict) else {}
                existing_response = existing_response if isinstance(existing_response, dict) else {}
                order_numbers = list(order_numbers) if isinstance(order_numbers, list) else []
                order_fills = dict(order_fills) if isinstance(order_fills, dict) else {}
                original_quantity = broker_decimal(original_raw)
                existing_filled = broker_decimal(existing_filled_raw)
                filled_before = broker_decimal(
                    request_data.get("filled_before_attempt") or existing_filled
                )
                current_quantity = broker_decimal(
                    request_data.get("current_quantity")
                    or max(Decimal("0"), original_quantity - filled_before)
                )
                attempt_filled, attempt_remaining, attempt_status = execution_fill_state(
                    row,
                    current_quantity,
                )
                if attempt_filled <= 0:
                    continue
                order_fills, order_fill_total = merge_order_fill_state(
                    order_fills,
                    order_no,
                    attempt_filled,
                )
                cumulative_filled = max(existing_filled, order_fill_total)
                if original_quantity > 0:
                    cumulative_filled = min(original_quantity, cumulative_filled)
                if cumulative_filled >= original_quantity > 0:
                    status = "FILLED"
                    remaining_quantity = Decimal("0")
                elif attempt_status == "PARTIALLY_FILLED":
                    status = "PARTIALLY_FILLED"
                    remaining_quantity = Decimal("0")
                else:
                    status = "PARTIAL"
                    remaining_quantity = max(
                        Decimal("0"),
                        min(original_quantity - cumulative_filled, attempt_remaining),
                    )
                if order_no not in order_numbers:
                    order_numbers.append(order_no)
                merged_response = {**existing_response, "execution": row}
                execution_json = json.dumps(row, ensure_ascii=False, default=str)
                cur.execute(
                    """
                    UPDATE kiwoom_us_mock_order_ledger
                    SET status=%s,response=%s::jsonb,
                        filled_quantity=%s,remaining_quantity=%s,
                        order_numbers=%s::jsonb,order_fills=%s::jsonb,
                        updated_at=NOW()
                    WHERE id=%s
                      AND (
                          status IS DISTINCT FROM %s
                          OR filled_quantity IS DISTINCT FROM %s
                          OR remaining_quantity IS DISTINCT FROM %s
                          OR order_fills IS DISTINCT FROM %s::jsonb
                          OR response->'execution' IS DISTINCT FROM %s::jsonb
                      )
                    """,
                    (
                        status,
                        json.dumps(merged_response, ensure_ascii=False, default=str),
                        cumulative_filled,
                        remaining_quantity,
                        json.dumps(order_numbers, ensure_ascii=False),
                        json.dumps(order_fills, ensure_ascii=False),
                        ledger_id,
                        status,
                        cumulative_filled,
                        remaining_quantity,
                        json.dumps(order_fills, ensure_ascii=False),
                        execution_json,
                    ),
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            return seen_order_numbers
        finally:
            cur.close()
        return seen_order_numbers

    def reconcile_broker_order_states(self, _execution_order_numbers: set[str] | None = None) -> int:
        """Close local active rows that Kiwoom no longer reports as open.

        The broker's open-order query is authoritative for order liveness.
        A grace window protects against API propagation lag, after which a
        row absent from that query becomes terminal and can no longer reserve
        cash or inventory forever.
        """
        try:
            open_rows = result_rows(self.client.us_open_orders())
        except Exception:
            return 0
        open_order_numbers = {
            (str(row.get("ord_no") or row.get("odno") or row.get("order_no") or "").strip().lstrip("0") or "0")
            for row in open_rows
            if str(row.get("ord_no") or row.get("odno") or row.get("order_no") or "").strip()
        }
        self.broker_open_order_numbers = open_order_numbers
        grace_seconds = max(
            120.0,
            self.settings.limit_order_timeout_seconds * 2,
        )
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT paper_trade_id,status,order_no,filled_quantity,error
                   FROM kiwoom_us_mock_order_ledger
                   WHERE status = ANY(%s)
                     AND COALESCE(submitted_at,created_at)
                         < NOW() - (%s * INTERVAL '1 second')""",
                (list(ACTIVE_STATUSES), grace_seconds),
            )
            stale = list(cur.fetchall())
        finally:
            cur.close()
            self.conn.commit()

        reconciled = 0
        for paper_trade_id, _status, order_no, filled_quantity, existing_error in stale:
            normalized = str(order_no or "").strip().lstrip("0") or "0"
            if order_no and normalized in open_order_numbers:
                continue
            confirmed_fill = broker_decimal(filled_quantity)
            terminal = "PARTIALLY_FILLED" if confirmed_fill > 0 else "EXPIRED"
            detail = str(existing_error or "").strip()
            if not detail:
                detail = "broker reconciliation: no open order; local active state finalized"
            self._update(int(paper_trade_id), terminal, error=detail)
            reconciled += 1
        return reconciled

    def _update(
        self,
        paper_trade_id: int,
        status: str,
        *,
        response: dict[str, Any] | None = None,
        order_no: str = "",
        error: str | None = None,
        submitted: bool = False,
    ) -> str:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """SELECT COALESCE(original_quantity,quantity),filled_quantity,
                          COALESCE(remaining_quantity,quantity),request,order_numbers,
                          response,order_fills
                   FROM kiwoom_us_mock_order_ledger
                   WHERE paper_trade_id=%s
                   FOR UPDATE""",
                (paper_trade_id,),
            )
            current = cur.fetchone()
            if current is None:
                self.conn.commit()
                return str(status or "").upper()
            original_quantity = broker_decimal(current[0])
            existing_filled = broker_decimal(current[1])
            existing_remaining = broker_decimal(current[2])
            request_data = current[3] if isinstance(current[3], dict) else {}
            order_numbers = list(current[4]) if isinstance(current[4], list) else []
            existing_response = current[5] if isinstance(current[5], dict) else {}
            order_fills = dict(current[6]) if isinstance(current[6], dict) else {}
            current_quantity = broker_decimal(
                request_data.get("current_quantity") or existing_remaining or original_quantity
            )
            filled_before = broker_decimal(
                request_data.get("filled_before_attempt") or existing_filled
            )
            attempt_filled, _attempt_remaining, attempt_status = execution_fill_state(
                response,
                current_quantity,
            )
            fill_order_no = str(order_no or extract_order_no(response or {}) or "")
            order_fills, order_fill_total = merge_order_fill_state(
                order_fills,
                fill_order_no,
                attempt_filled,
            )
            cumulative_filled = max(existing_filled, order_fill_total)
            if original_quantity > 0:
                cumulative_filled = min(original_quantity, cumulative_filled)
            final_status = str(status or "").upper()
            if final_status == "SUBMITTED" and attempt_filled > 0:
                if cumulative_filled >= original_quantity > 0:
                    final_status = "FILLED"
                elif attempt_status == "PARTIALLY_FILLED":
                    final_status = "PARTIALLY_FILLED"
                else:
                    final_status = "PARTIAL"
            elif final_status in {"CANCELLED", "EXPIRED"} and cumulative_filled > 0:
                final_status = "PARTIALLY_FILLED"
            remaining_quantity = (
                Decimal("0")
                if final_status in {"FILLED", "PARTIALLY_FILLED", "CANCELLED", "EXPIRED", "REJECTED", "BLOCKED"}
                else max(Decimal("0"), original_quantity - cumulative_filled)
            )
            if order_no and order_no not in order_numbers:
                order_numbers.append(order_no)
            if response is None:
                stored_response = existing_response
            elif attempt_filled <= 0 and existing_response:
                # A cancel acknowledgement must not erase the execution block
                # that proved an earlier partial fill.
                stored_response = {**existing_response, "cancellation": response}
            else:
                stored_response = response
            cur.execute(
                """
                UPDATE kiwoom_us_mock_order_ledger
                SET status=%s,response=%s::jsonb,
                    -- Preserve a broker order number when a later status or
                    -- error update does not carry one.  Clearing it made a
                    -- submitted order look untracked and caused duplicate
                    -- recovery attempts.
                    order_no=COALESCE(NULLIF(%s,''),order_no),error=%s,
                    filled_quantity=%s,remaining_quantity=%s,
                    order_numbers=%s::jsonb,order_fills=%s::jsonb,
                    submitted_at=CASE WHEN %s THEN NOW() ELSE submitted_at END,
                    updated_at=NOW()
                WHERE paper_trade_id=%s
                """,
                (
                    final_status,
                    json.dumps(stored_response, ensure_ascii=False, default=str),
                    order_no or None,
                    error,
                    cumulative_filled,
                    remaining_quantity,
                    json.dumps(order_numbers, ensure_ascii=False),
                    json.dumps(order_fills, ensure_ascii=False),
                    submitted,
                    paper_trade_id,
                ),
            )
            if (
                final_status in {"BLOCKED", "REJECTED", "CANCELLED", "EXPIRED"}
                and cumulative_filled == 0
            ):
                cur.execute(
                    "UPDATE paper_trades SET realized_pnl=NULL WHERE id=%s AND UPPER(side)='SELL'",
                    (paper_trade_id,),
                )
            self.conn.commit()
            return final_status
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Mirror US paper fills to Kiwoom overseas mock investment")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--kiwoom-env-file", default=".env.kiwoom.us.mock")
    parser.add_argument("--interval", type=float)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)

    load_dotenv(args.env_file)
    load_dotenv(args.kiwoom_env_file)
    try:
        settings = USExecutorSettings.from_env(interval_seconds=args.interval)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        print("error: DATABASE_URL is required", file=sys.stderr)
        return 2

    running = True
    cached_account_check: dict[str, Any] | None = None
    last_account_check_at = 0.0

    def stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    last_log = ""

    def report(state: str, detail: str, **extra: Any) -> None:
        nonlocal last_log
        extra.setdefault("start_at", settings.start_at.isoformat())
        extra.setdefault("start_after_id", settings.start_after_id)
        write_status(settings.status_file, state, detail, **extra)
        message = f"kiwoom US mock executor state={state} detail={detail}"
        if message != last_log:
            print(message, flush=True)
            last_log = message

    while running:
        executor: KiwoomUSMockExecutor | None = None
        config: KiwoomConfig | None = None
        try:
            if not settings.enabled:
                report("disabled", "KIWOOM_US_MOCK_ORDER_ENABLED=false")
                if args.once:
                    return 3
                time.sleep(settings.retry_seconds)
                continue
            config = KiwoomConfig.from_env(args.kiwoom_env_file)
            if config.mode != "mock":
                raise PermissionError("US mock executor requires KIWOOM_MODE=mock")
            if not config.live_trading_enabled:
                raise PermissionError("US mock order switch is disabled")
            client = KiwoomClient(config)
            client.token()
            account_check_interval = max(30.0, float(os.getenv("KIWOOM_US_MOCK_ACCOUNT_CHECK_SECONDS", "300")))
            if cached_account_check is None or time.monotonic() - last_account_check_at >= account_check_interval:
                cached_account_check = verify_expected_account(client)
                last_account_check_at = time.monotonic()
            account_check = cached_account_check
            if not account_check["matches"]:
                report(
                    "waiting_account",
                    (
                        "키움 해외 계좌 불일치 · "
                        f"설정 {account_check['expected_masked']} · "
                        f"연결 {account_check['actual_masked']}"
                    ),
                    broker_account_ready=False,
                    account_mismatch=True,
                    expected_account=account_check["expected_masked"],
                    actual_account=account_check["actual_masked"],
                )
                if args.once:
                    return 6
                time.sleep(settings.retry_seconds)
                continue
            if datetime.now(KST) < settings.start_at:
                report(
                    "scheduled",
                    f"해외 모의계좌 인증 정상 · {settings.start_at.isoformat()}부터 주문 전달",
                    account_mismatch=False,
                    expected_account=account_check["expected_masked"],
                    actual_account=account_check["actual_masked"],
                )
                if args.once:
                    return 0
                time.sleep(min(settings.retry_seconds, 60.0))
                continue
            account = us_account_snapshot(
                client,
                include_trades=False,
                starting_equity=Decimal(str(config.starting_equity or 0)),
            )
            if not account["ready"]:
                report(
                    "waiting_account",
                    "키움 해외 모의계좌 등록/App Key 연결 대기",
                    broker_account_ready=False,
                    broker_message=account["message"],
                    account_mismatch=False,
                    expected_account=account_check["expected_masked"],
                    actual_account=account_check["actual_masked"],
                )
                if args.once:
                    return 6
                time.sleep(settings.retry_seconds)
                continue
            executor = KiwoomUSMockExecutor(database_url, client, settings)
            # Fail closed before accepting a new strategy intent. First bring
            # execution/order liveness up to date, then repair holdings from
            # the broker snapshot. If a quantity still cannot be reconciled,
            # do not place another order on top of ambiguous inventory.
            execution_order_numbers = executor.reconcile_executions()
            executor.reconcile_broker_order_states(execution_order_numbers)
            reconciled_positions = executor.reconcile_paper_positions(account["positions"])
            pre_order_mismatches = executor.position_reconciliation_mismatches(
                account["positions"]
            )
            if pre_order_mismatches:
                report(
                    "reconciliation_error",
                    "키움 계좌와 전략 원장 수량 불일치 · 신규 주문 안전 중단",
                    counts={
                        "submitted": 0,
                        "filled": 0,
                        "partial": 0,
                        "partially_filled": 0,
                        "rejected": 0,
                        "blocked": 0,
                        "unknown": 0,
                    },
                    reconciled_positions=reconciled_positions,
                    ledger_consistent=False,
                    quantity_mismatches=pre_order_mismatches,
                    broker_open_orders=len(executor.broker_open_order_numbers),
                    broker_account_ready=True,
                    broker_cash=account["cash"],
                    broker_equity=account["equity"],
                    broker_positions=len(account["positions"]),
                    account_mismatch=False,
                    expected_account=account_check["expected_masked"],
                    actual_account=account_check["actual_masked"],
                )
                if args.once:
                    return 8
                time.sleep(settings.interval_seconds)
                continue
            counts = executor.process_once(
                account["positions"],
                order_state_reconciled=True,
            )
            if executor.broker_order_activity:
                # Never reconcile strategy ownership from the pre-order
                # snapshot.  A market fill can change the broker quantity in
                # the same cycle; reusing the old quantity was the direct
                # cause of strategy allocations exceeding the actual account.
                try:
                    account = us_account_snapshot(
                        client,
                        include_trades=False,
                        starting_equity=Decimal(str(config.starting_equity or 0)),
                    )
                except Exception as exc:
                    report(
                        "reconciling",
                        "주문 후 키움 계좌 재조회 대기 · 기존 스냅샷으로 원장을 갱신하지 않음",
                        broker_account_ready=True,
                        account_mismatch=False,
                        reconciliation_error=safe_error(exc, config),
                    )
                    if args.once:
                        return 7
                    time.sleep(settings.interval_seconds)
                    continue
            reconciled_positions += executor.reconcile_paper_positions(account["positions"])
            cumulative_realized_pnl = executor.cumulative_realized_pnl()
            starting_equity = Decimal(str(config.starting_equity or 0))
            if starting_equity > 0:
                account["realized_pnl"] = cumulative_realized_pnl
                account["total_pnl"] = cumulative_realized_pnl + broker_decimal(
                    account.get("unrealized_pnl")
                )
                account["equity"] = starting_equity + account["total_pnl"]
                account["return_pct"] = account["total_pnl"] / starting_equity * 100
                account["settlement_pending"] = (
                    account["equity"]
                    - broker_decimal(account.get("cash"))
                    - broker_decimal(account.get("position_value"))
                )
            reconciled_accounts = 0
            if env_enabled("KIWOOM_US_MOCK_RECONCILE_PAPER_CASH"):
                reconciled_accounts = executor.reconcile_paper_account_cash(
                    account["cash"],
                    account["equity"],
                    account["positions"],
                )
            quantity_mismatches = executor.position_reconciliation_mismatches(account["positions"])
            ledger_consistent = not quantity_mismatches
            report(
                "running" if ledger_consistent else "reconciliation_error",
                (
                    "키움 해외 모의계좌 주문 전달 중"
                    if any(counts.values()) and ledger_consistent
                    else "정상 실행 중 · 미국 진입/청산 신호 대기"
                    if ledger_consistent
                    else "키움 계좌와 전략 원장 수량 불일치"
                ),
                counts=counts,
                reconciled_positions=reconciled_positions,
                reconciled_accounts=reconciled_accounts,
                ledger_consistent=ledger_consistent,
                quantity_mismatches=quantity_mismatches,
                broker_open_orders=len(executor.broker_open_order_numbers),
                broker_account_ready=True,
                broker_cash=account["cash"],
                broker_equity=account["equity"],
                broker_realized_pnl=account.get("realized_pnl"),
                broker_positions=len(account["positions"]),
                account_mismatch=False,
                expected_account=account_check["expected_masked"],
                actual_account=account_check["actual_masked"],
            )
            if args.once:
                return 0
            time.sleep(settings.interval_seconds)
        except (ValueError, PermissionError) as exc:
            report("configuration_error", safe_error(exc, config))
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
