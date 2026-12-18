"""Guarded bridge from US paper strategy fills to the Kiwoom live account.

The default mode is validation-only.  It reads strategy fills, refreshes the
live account, and runs the same account/orderable checks as the manual live
gateway without sending an order.  Actual transmission requires *both* the
environment switch and an explicit CLI confirmation, so installing or
restarting the validator can never place a live order by accident.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pg8000.dbapi

from kis_us_trader.config import load_dotenv

from .config import KiwoomConfig
from .live_us import (
    KiwoomUSLiveGateway,
    ensure_live_us_schema,
    liquidation_only_active,
    us_regular_session_open,
)
from .us_mock_executor import US_EXCHANGE_OVERRIDES, normalize_exchange, normalize_symbol


@dataclass(frozen=True)
class LiveExecutorSettings:
    poll_seconds: float = 5.0
    batch_size: int = 20
    start_after_id: int = 0
    status_file: Path = Path("logs/kiwoom-us-live-executor-status.json")
    auto_enabled: bool = False
    confirmation: str = "LIVE-AUTO"
    account_timeout_seconds: float = 30.0
    liquidation_only: bool = False
    liquidation_market_date: date | None = None

    @classmethod
    def from_env(cls) -> "LiveExecutorSettings":
        return cls(
            poll_seconds=max(2.0, float(os.getenv("KIWOOM_US_LIVE_AUTO_POLL_SECONDS", "5"))),
            batch_size=max(1, min(100, int(os.getenv("KIWOOM_US_LIVE_AUTO_BATCH_SIZE", "20")))),
            start_after_id=max(0, int(os.getenv("KIWOOM_US_LIVE_AUTO_START_AFTER_ID", "0"))),
            status_file=Path(
                os.getenv(
                    "KIWOOM_US_LIVE_AUTO_STATUS_FILE",
                    "logs/kiwoom-us-live-executor-status.json",
                )
            ).expanduser(),
            auto_enabled=os.getenv("KIWOOM_US_LIVE_AUTO_ENABLED", "false").lower()
            in {"1", "true", "yes", "on"},
            confirmation=os.getenv("KIWOOM_US_LIVE_AUTO_CONFIRMATION", "LIVE-AUTO")
            or "LIVE-AUTO",
            account_timeout_seconds=max(
                10.0,
                float(os.getenv("KIWOOM_US_LIVE_AUTO_ACCOUNT_TIMEOUT_SECONDS", "30")),
            ),
            liquidation_only=os.getenv("KIWOOM_US_LIVE_LIQUIDATION_ONLY", "false").lower()
            in {"1", "true", "yes", "on"},
            liquidation_market_date=_parse_market_date(
                os.getenv("KIWOOM_US_LIVE_LIQUIDATION_DATE", "")
            ),
        )


def _parse_market_date(value: str | None) -> date | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def _db(database_url: str):
    from urllib.parse import urlparse

    parsed = urlparse(database_url)
    return pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )


def ensure_schema(database_url: str) -> None:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS kiwoom_us_live_auto_ledger (
                id BIGSERIAL PRIMARY KEY,
                paper_trade_id BIGINT NOT NULL UNIQUE,
                side TEXT NOT NULL,
                symbol TEXT NOT NULL,
                exchange TEXT NOT NULL,
                quantity NUMERIC(20,8) NOT NULL,
                reference_price NUMERIC(20,8) NOT NULL,
                mode TEXT NOT NULL,
                status TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                live_ledger_key TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


def _paper_trades(database_url: str, after_id: int, limit: int) -> list[dict[str, Any]]:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT t.id,t.account_id,t.ts,t.side,t.symbol,t.exchange,t.qty,t.price,
                   t.reason,t.strategy_snapshot
              FROM paper_trades t
              JOIN paper_accounts a ON a.account_id=t.account_id
             WHERE a.market='US' AND t.id>%s
               AND UPPER(t.side) IN ('BUY','SELL')
               AND COALESCE(t.strategy_snapshot->>'manual','false') <> 'true'
             ORDER BY t.id ASC
             LIMIT %s
            """,
            (after_id, limit),
        )
        rows = []
        for row in cur.fetchall():
            symbol = normalize_symbol(str(row[4] or ""))
            raw_exchange = str(row[5] or "").strip()
            exchange = normalize_exchange(raw_exchange) or US_EXCHANGE_OVERRIDES.get(symbol, "ND")
            rows.append(
                {
                    "id": int(row[0]),
                    "account_id": str(row[1]),
                    "time": row[2],
                    "side": str(row[3]).upper(),
                    "symbol": symbol,
                    "exchange": exchange,
                    "quantity": Decimal(str(row[6] or 0)),
                    "price": Decimal(str(row[7] or 0)),
                    "reason": str(row[8] or ""),
                    "strategy_snapshot": row[9] if isinstance(row[9], dict) else {},
                }
            )
        return rows
    finally:
        cur.close()
        conn.close()


def _already_processed(database_url: str, paper_trade_id: int) -> bool:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT 1
              FROM kiwoom_us_live_auto_ledger
             WHERE paper_trade_id=%s AND status IN ('VALIDATED','SUBMITTED')
            """,
            (paper_trade_id,),
        )
        return cur.fetchone() is not None
    finally:
        cur.close()
        conn.close()


def _ledger_recorded(database_url: str, paper_trade_id: int) -> bool:
    """Return whether an audit row exists, including intentional BLOCKED rows."""
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT 1 FROM kiwoom_us_live_auto_ledger WHERE paper_trade_id=%s",
            (paper_trade_id,),
        )
        return cur.fetchone() is not None
    finally:
        cur.close()
        conn.close()


def _position_quantity(position: dict[str, Any]) -> int:
    raw = Decimal(str(position.get("quantity") or position.get("qty") or 0))
    integral = raw.to_integral_value()
    if raw <= 0 or raw != integral:
        return 0
    return int(integral)


def _liquidation_id(market_date: date, symbol: str) -> int:
    """Stable negative ID for one account/symbol liquidation audit row."""
    import zlib

    digest = zlib.crc32(f"{market_date.isoformat()}:{symbol}".encode("utf-8"))
    return -1_000_000_000_000 - int(digest)


def _liquidation_trade(
    market_date: date,
    position: dict[str, Any],
) -> dict[str, Any] | None:
    symbol = normalize_symbol(str(position.get("symbol") or position.get("ticker") or ""))
    quantity = _position_quantity(position)
    if not symbol or quantity <= 0:
        return None
    reference_price = Decimal(
        str(
            position.get("current_price")
            or position.get("price")
            or position.get("last_price")
            or 0
        )
    )
    if reference_price <= 0:
        return None
    exchange = normalize_exchange(str(position.get("exchange") or ""))
    exchange = exchange or US_EXCHANGE_OVERRIDES.get(symbol, "ND")
    return {
        "id": _liquidation_id(market_date, symbol),
        "account_id": "kiwoom-live",
        "time": datetime.now(timezone.utc),
        "side": "SELL",
        "symbol": symbol,
        "exchange": exchange,
        "quantity": Decimal(quantity),
        "price": reference_price,
        "reason": "liquidation-only",
        "strategy_snapshot": {"manual": True, "liquidation_only": True},
    }


def _liquidate_positions(
    database_url: str,
    gateway: KiwoomUSLiveGateway,
    settings: LiveExecutorSettings,
    account: dict[str, Any],
    *,
    execute: bool,
    market_date: date,
) -> dict[str, int]:
    counts = {
        "positions": 0,
        "submitted": 0,
        "validated": 0,
        "blocked": 0,
        "cancelled": 0,
    }
    for position in account.get("positions") or []:
        trade = _liquidation_trade(market_date, position)
        if trade is None:
            continue
        counts["positions"] += 1
        if _already_processed(database_url, trade["id"]):
            continue
        try:
            result = _call_with_timeout(
                lambda: gateway.submit_order(
                    idempotency_key=f"liquidation-{market_date.isoformat()}-{trade['symbol']}",
                    username="liquidation-only",
                    side="SELL",
                    symbol=trade["symbol"],
                    exchange=trade["exchange"],
                    quantity=int(trade["quantity"]),
                    order_type="MARKET",
                    price=trade["price"],
                    execute=execute,
                    confirmation=settings.confirmation if execute else "",
                    auto_scale=True,
                    liquidation=True,
                ),
                settings.account_timeout_seconds,
            )
            broker_status = str(result.get("status") or "").upper()
            if broker_status in {"BLOCKED", "UNKNOWN", "REJECTED"}:
                status = broker_status
                detail = str(result.get("error") or result.get("status") or status)
                counts["blocked"] += 1
            else:
                status = "SUBMITTED" if execute else "VALIDATED"
                detail = broker_status or status
                counts["submitted" if execute else "validated"] += 1
            _record(
                database_url,
                trade,
                mode="execute" if execute else "validate",
                status=status,
                detail=detail,
                live_ledger_key=f"liquidation-{market_date.isoformat()}-{trade['symbol']}",
            )
        except Exception as exc:
            _record(
                database_url,
                trade,
                mode="execute" if execute else "validate",
                status="BLOCKED",
                detail=str(exc)[:500],
                live_ledger_key=f"liquidation-{market_date.isoformat()}-{trade['symbol']}",
            )
            counts["blocked"] += 1
    return counts


def _cancel_open_orders(
    gateway: KiwoomUSLiveGateway,
    settings: LiveExecutorSettings,
    account: dict[str, Any],
    *,
    execute: bool,
    market_date: date,
) -> dict[str, int]:
    """Cancel stale orders before sending liquidation market orders."""
    counts = {"seen": 0, "cancelled": 0, "blocked": 0}
    for order in account.get("open_orders") or []:
        order_no = str(order.get("order_no") or "").strip()
        symbol = normalize_symbol(str(order.get("symbol") or ""))
        if not order_no or not symbol:
            counts["blocked"] += 1
            continue
        counts["seen"] += 1
        exchange = normalize_exchange(str(order.get("exchange") or ""))
        exchange = exchange or US_EXCHANGE_OVERRIDES.get(symbol, "ND")
        try:
            result = _call_with_timeout(
                lambda: gateway.cancel_order(
                    idempotency_key=f"liquidation-cancel-{market_date.isoformat()}-{order_no}",
                    username="liquidation-only",
                    order_no=order_no,
                    symbol=symbol,
                    exchange=exchange,
                    execute=execute,
                    confirmation=settings.confirmation if execute else "",
                ),
                settings.account_timeout_seconds,
            )
            status = str(result.get("status") or "").upper()
            if status in {"CANCELLED", "VALIDATED"}:
                counts["cancelled"] += 1
            else:
                counts["blocked"] += 1
        except Exception:
            counts["blocked"] += 1
    return counts


def _record(
    database_url: str,
    trade: dict[str, Any],
    *,
    mode: str,
    status: str,
    detail: str,
    live_ledger_key: str,
) -> None:
    conn = _db(database_url)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            INSERT INTO kiwoom_us_live_auto_ledger
                (paper_trade_id,side,symbol,exchange,quantity,reference_price,
                 mode,status,detail,live_ledger_key)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (paper_trade_id) DO UPDATE SET
                mode=EXCLUDED.mode,status=EXCLUDED.status,detail=EXCLUDED.detail,
                quantity=EXCLUDED.quantity,reference_price=EXCLUDED.reference_price,
                updated_at=NOW()
            """,
            (
                trade["id"], trade["side"], trade["symbol"], trade["exchange"],
                trade["quantity"], trade["price"], mode, status, detail,
                live_ledger_key,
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
    payload = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "state": state,
        "detail": detail,
        **extra,
    }
    temporary = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")
    temporary.replace(path)


def _load_start_after_id(path: Path, configured: int) -> int:
    """Resume after the last audited paper intent across service restarts."""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        persisted = int(payload.get("start_after_id") or 0)
        return max(configured, persisted)
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return configured


def _call_with_timeout(function: Any, timeout_seconds: float) -> Any:
    """Bound a blocking broker call so a dead network cannot stall the loop."""
    result: list[Any] = []
    failure: list[BaseException] = []

    def run() -> None:
        try:
            result.append(function())
        except BaseException as exc:  # propagate the original broker error
            failure.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout_seconds)
    if thread.is_alive():
        raise TimeoutError(f"Kiwoom call timed out after {timeout_seconds:.0f}s")
    if failure:
        raise failure[0]
    return result[0] if result else None


def validate_once(
    database_url: str,
    gateway: KiwoomUSLiveGateway,
    settings: LiveExecutorSettings,
    *,
    execute: bool = False,
) -> dict[str, Any]:
    """Validate or submit the next paper strategy fills.

    ``execute`` is intentionally false by default.  A caller must explicitly
    pass it *and* enable ``KIWOOM_US_LIVE_AUTO_ENABLED``; otherwise the same
    path only records a validation result in the local audit tables.
    """
    if execute and not settings.auto_enabled:
        raise PermissionError("KIWOOM_US_LIVE_AUTO_ENABLED is false")
    trades = _paper_trades(database_url, settings.start_after_id, settings.batch_size)
    counts = {"seen": 0, "validated": 0, "submitted": 0, "blocked": 0}
    last_id = settings.start_after_id
    liquidation_active = liquidation_only_active(
        settings.liquidation_only,
        settings.liquidation_market_date,
    )
    if liquidation_active:
        market_date = settings.liquidation_market_date
        if market_date is None:  # defensive; active mode always has a date
            raise RuntimeError("liquidation-only mode requires a valid market date")
        # In this mode the account is polled even when there are no new paper
        # intents.  This is what guarantees that a position already held in
        # the live account is closed once the regular US session opens.
        account = _call_with_timeout(
            lambda: gateway.account_status(force=True), settings.account_timeout_seconds
        )
        if not account.get("connected") or account.get("account_mismatch"):
            raise RuntimeError("live account is not ready or does not match expected account")
        cancellation = _cancel_open_orders(
            gateway,
            settings,
            account,
            execute=execute,
            market_date=market_date,
        )
        if cancellation["blocked"]:
            counts["blocked"] += cancellation["blocked"]
        for trade in trades:
            last_id = max(last_id, trade["id"])
            counts["seen"] += 1
            if not _ledger_recorded(database_url, trade["id"]):
                # Consume today's paper intents without allowing a paper BUY
                # to leak into the live account.  Live liquidation is driven
                # from the broker-confirmed positions below, not from paper
                # quantities which may be stale or optimistic.
                _record(
                    database_url,
                    trade,
                    mode="execute" if execute else "validate",
                    status="BLOCKED" if trade["side"] == "BUY" else "SKIPPED",
                    detail="US live liquidation-only mode; no new entries",
                    live_ledger_key=f"paper-{trade['id']}",
                )
                if trade["side"] == "BUY":
                    counts["blocked"] += 1
        if not us_regular_session_open():
            return {
                "counts": counts,
                "last_id": last_id,
                "account": account,
                "liquidation_only": True,
                "liquidation_ready": False,
                "liquidation": {
                    "positions": 0,
                    "submitted": 0,
                    "validated": 0,
                    "blocked": 0,
                    "cancelled": cancellation["cancelled"],
                },
            }
        liquidation_counts = _liquidate_positions(
            database_url,
            gateway,
            settings,
            account,
            execute=execute,
            market_date=market_date,
        )
        liquidation_counts["cancelled"] += cancellation["cancelled"]
        counts["submitted"] += liquidation_counts["submitted"]
        counts["validated"] += liquidation_counts["validated"]
        counts["blocked"] += liquidation_counts["blocked"]
        return {
            "counts": counts,
            "last_id": last_id,
            "account": account,
            "liquidation_only": True,
            "liquidation_ready": True,
            "liquidation": liquidation_counts,
        }
    # Keep the paper engine running as the signal producer, but do not poll
    # the broker on every idle cycle.  This gives the live bridge priority
    # when a new paper intent appears while avoiding needless account/TR
    # requests (and Kiwoom flow-limit errors) between signals.
    if not trades:
        return {"counts": counts, "last_id": last_id, "account": {}}

    account = _call_with_timeout(
        lambda: gateway.account_status(force=True), settings.account_timeout_seconds
    )
    if not account.get("connected") or account.get("account_mismatch"):
        raise RuntimeError("live account is not ready or does not match expected account")
    if account.get("open_orders"):
        raise RuntimeError("live open orders exist; automatic bridge is paused")

    for trade in trades:
        last_id = trade["id"]
        counts["seen"] += 1
        if _already_processed(database_url, trade["id"]):
            continue
        if (
            trade["quantity"] <= 0
            or trade["quantity"] != trade["quantity"].to_integral_value()
            or trade["price"] <= 0
        ):
            _record(
                database_url,
                trade,
                mode="execute" if execute else "validate",
                status="BLOCKED",
                detail="paper trade has invalid quantity or price",
                live_ledger_key=f"paper-{trade['id']}",
            )
            counts["blocked"] += 1
            continue
        try:
            result = _call_with_timeout(
                lambda: gateway.submit_order(
                    idempotency_key=f"paper-{trade['id']}",
                    username="paper-strategy-bridge",
                    side=trade["side"],
                    symbol=trade["symbol"],
                    exchange=trade["exchange"],
                    quantity=int(trade["quantity"]),
                    order_type="LIMIT",
                    price=trade["price"],
                    execute=execute,
                    confirmation=settings.confirmation if execute else "",
                    auto_scale=True,
                ),
                settings.account_timeout_seconds,
            )
            actual_quantity = int(result.get("quantity") or trade["quantity"])
            recorded_trade = {**trade, "quantity": actual_quantity}
            scaled_from = result.get("scaled_from_quantity")
            broker_status = str(result.get("status") or "").upper()
            if broker_status in {"BLOCKED", "UNKNOWN", "REJECTED"}:
                status = broker_status
                detail = str(result.get("error") or result.get("status") or status)
            else:
                status = "SUBMITTED" if execute else "VALIDATED"
                detail = broker_status or status
            if scaled_from is not None and int(scaled_from) > actual_quantity:
                detail += f" · scaled {int(scaled_from)}→{actual_quantity}"
            _record(
                database_url,
                recorded_trade,
                mode="execute" if execute else "validate",
                status=status,
                detail=detail,
                live_ledger_key=f"paper-{trade['id']}",
            )
            if status in {"BLOCKED", "UNKNOWN", "REJECTED"}:
                counts["blocked"] += 1
            else:
                counts["submitted" if execute else "validated"] += 1
        except Exception as exc:
            _record(
                database_url,
                trade,
                mode="execute" if execute else "validate",
                status="BLOCKED",
                detail=str(exc)[:500],
                live_ledger_key=f"paper-{trade['id']}",
            )
            counts["blocked"] += 1
    return {"counts": counts, "last_id": last_id, "account": account}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Guarded US paper-to-Kiwoom live bridge")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--kiwoom-env-file", default=".env.kiwoom")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--execute", action="store_true", help="send live orders; never used by default")
    parser.add_argument("--confirm-live", action="store_true", help="second explicit confirmation for live mode")
    args = parser.parse_args(argv)
    load_dotenv(args.env_file)
    load_dotenv(args.kiwoom_env_file)
    settings = LiveExecutorSettings.from_env()
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        print("error: DATABASE_URL is required", flush=True)
        return 2
    if args.execute and not args.confirm_live:
        print("error: --confirm-live is required with --execute", flush=True)
        return 3
    if args.execute and not settings.auto_enabled:
        print("error: KIWOOM_US_LIVE_AUTO_ENABLED is false", flush=True)
        return 3
    try:
        config = KiwoomConfig.from_env(args.kiwoom_env_file)
        gateway = KiwoomUSLiveGateway(database_url, env_file=args.kiwoom_env_file)
        ensure_live_us_schema(database_url)
        ensure_schema(database_url)
    except Exception as exc:
        _write_status(settings.status_file, "error", str(exc)[:500])
        print(f"error: {exc}", flush=True)
        return 4

    running = True

    def stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    last_id = _load_start_after_id(settings.status_file, settings.start_after_id)
    account_label = ""
    while running:
        try:
            current = LiveExecutorSettings(
                poll_seconds=settings.poll_seconds,
                batch_size=settings.batch_size,
                start_after_id=last_id,
                status_file=settings.status_file,
                auto_enabled=settings.auto_enabled,
                confirmation=settings.confirmation,
                account_timeout_seconds=settings.account_timeout_seconds,
                liquidation_only=settings.liquidation_only,
                liquidation_market_date=settings.liquidation_market_date,
            )
            result = validate_once(database_url, gateway, current, execute=args.execute)
            last_id = result["last_id"]
            account_label = str(result.get("account", {}).get("account") or account_label)
            state = "running" if args.execute else "validation"
            counts = result["counts"]
            if result.get("liquidation_only"):
                state = "liquidation_only" if args.execute else "liquidation_validation"
                liquidation = result.get("liquidation") or {}
                if not result.get("liquidation_ready"):
                    detail = "liquidation-only: waiting for US regular session"
                elif liquidation.get("submitted"):
                    detail = f"liquidation-only: live sells submitted: {liquidation['submitted']}"
                elif liquidation.get("blocked"):
                    detail = f"liquidation-only: blocked: {liquidation['blocked']}"
                else:
                    detail = "liquidation-only: no live positions"
            elif args.execute:
                if counts["submitted"]:
                    detail = f"live orders submitted: {counts['submitted']}"
                elif counts["blocked"]:
                    detail = f"no live orders; blocked: {counts['blocked']}"
                else:
                    detail = "no new paper fills"
            else:
                detail = "paper intents validated; no live orders sent"
            _write_status(
                settings.status_file,
                state,
                detail,
                mode="execute" if args.execute else "validate",
                start_after_id=last_id,
                counts=counts,
                account=account_label or None,
                liquidation_only=bool(result.get("liquidation_only")),
                liquidation_ready=result.get("liquidation_ready"),
                liquidation=result.get("liquidation"),
            )
            if args.once:
                return 0
            time.sleep(settings.poll_seconds)
        except Exception as exc:
            _write_status(settings.status_file, "blocked", str(exc)[:500], mode="execute" if args.execute else "validate")
            if args.once:
                return 5
            time.sleep(max(settings.poll_seconds, 15.0))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
