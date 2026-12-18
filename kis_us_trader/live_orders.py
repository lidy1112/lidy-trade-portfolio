from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import urlparse

import pg8000.dbapi

from .client import KISClient, domestic_symbol_code
from .live_accounting import LiveStrategyLedger, ensure_live_accounting_schema

KST = timezone(timedelta(hours=9))


@dataclass(frozen=True)
class OrderLimits:
    max_order_notional: Decimal = Decimal("1000000")
    max_daily_notional: Decimal = Decimal("5000000")
    max_orders_per_day: int = 20

    @classmethod
    def from_env(cls) -> "OrderLimits":
        return cls(
            Decimal(os.getenv("KIS_KR_MAX_ORDER_NOTIONAL", "1000000")),
            Decimal(os.getenv("KIS_KR_MAX_DAILY_NOTIONAL", "5000000")),
            int(os.getenv("KIS_KR_MAX_ORDERS_PER_DAY", "20")),
        )


class DomesticOrderGateway:
    """Persistent, idempotent boundary between a strategy signal and KIS cash orders."""

    def __init__(self, database_url: str, client: KISClient, limits: OrderLimits | None = None) -> None:
        self.database_url = database_url
        parsed = urlparse(database_url)
        self.conn = pg8000.dbapi.connect(
            user=parsed.username, password=parsed.password, host=parsed.hostname,
            port=parsed.port or 5432, database=parsed.path.lstrip("/"),
        )
        self.conn.autocommit = False
        self.client = client
        self.limits = limits or OrderLimits.from_env()
        self.ensure_schema()

    def close(self) -> None:
        self.conn.close()

    def ensure_schema(self) -> None:
        cur = self.conn.cursor()
        try:
            ensure_live_accounting_schema(cur)
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def submit(
        self,
        *,
        idempotency_key: str,
        strategy: str,
        side: str,
        symbol: str,
        quantity: int,
        price: str,
        order_type: str = "00",
        exchange: str = "KRX",
        execute: bool = False,
    ) -> dict[str, Any]:
        if not idempotency_key.strip():
            raise ValueError("idempotency_key is required")
        strategy = strategy.strip()
        if not strategy or len(strategy) > 64:
            raise ValueError("strategy is required and must be at most 64 characters")
        code = domestic_symbol_code(symbol)
        normalized_side = side.strip().lower()
        if normalized_side not in {"buy", "sell"}:
            raise ValueError("side must be buy or sell")
        if quantity <= 0:
            raise ValueError("quantity must be positive")
        notional = Decimal(price) * quantity
        if notional > self.limits.max_order_notional:
            raise ValueError(f"order notional exceeds limit {self.limits.max_order_notional}")
        if execute and self.client.config.env == "live" and os.getenv("KIS_LIVE_TRADING_ENABLED", "false").lower() != "true":
            raise PermissionError("live orders are locked; set KIS_LIVE_TRADING_ENABLED=true after validation")
        if execute and normalized_side == "sell":
            ledger = LiveStrategyLedger(self.database_url)
            try:
                available = ledger.available_quantity(
                    environment=self.client.config.env,
                    market="KR",
                    strategy=strategy,
                    symbol=code,
                    exchange=exchange,
                )
            finally:
                ledger.close()
            if Decimal(quantity) > available:
                raise ValueError(
                    f"strategy inventory shortage: requested {quantity}, available {available}"
                )

        cur = self.conn.cursor()
        try:
            cur.execute("SELECT response, status FROM kis_order_ledger WHERE idempotency_key=%s", (idempotency_key,))
            existing = cur.fetchone()
            if existing:
                return {"duplicate": True, "status": existing[1], "response": existing[0]}
            start = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
            cur.execute(
                """
                SELECT count(*), coalesce(sum(requested_notional),0) FROM kis_order_ledger
                WHERE market='KR' AND environment=%s AND created_at >= %s AND status NOT IN ('REJECTED','DRY_RUN')
                """,
                (self.client.config.env, start),
            )
            count, total = cur.fetchone()
            if count >= self.limits.max_orders_per_day:
                raise ValueError("daily order count limit reached")
            if Decimal(str(total)) + notional > self.limits.max_daily_notional:
                raise ValueError("daily order notional limit reached")
            request = {"side": normalized_side, "symbol": code, "quantity": quantity, "price": price, "order_type": order_type, "exchange": exchange}
            cur.execute(
                """
                INSERT INTO kis_order_ledger
                (idempotency_key,market,environment,strategy,side,symbol,quantity,requested_price,requested_notional,status,request,exchange,currency)
                VALUES (%s,'KR',%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,'KRW')
                """,
                (idempotency_key, self.client.config.env, strategy, normalized_side, code, quantity, price, notional, "PENDING" if execute else "DRY_RUN", json.dumps(request), exchange.upper()),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

        try:
            response = self.client.domestic_order(normalized_side, code, quantity, price, order_type, exchange, execute)
            output = response.get("output") or {}
            status = "SUBMITTED" if execute else "DRY_RUN"
            self._update(idempotency_key, status, response, output.get("ODNO"), output.get("KRX_FWDG_ORD_ORGNO"), None)
            return {"duplicate": False, "status": status, "response": response}
        except Exception as exc:
            self._update(idempotency_key, "REJECTED", {}, None, None, str(exc))
            raise

    def _update(self, key: str, status: str, response: dict[str, Any], order_no: Any, organization_no: Any, error: str | None) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                UPDATE kis_order_ledger SET status=%s,response=%s::jsonb,kis_order_no=%s,
                    kis_organization_no=%s,error=%s,updated_at=now() WHERE idempotency_key=%s
                """,
                (status, json.dumps(response, default=str), order_no, organization_no, error, key),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()
