from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import pg8000.dbapi

KST = ZoneInfo("Asia/Seoul")
ZERO = Decimal("0")


class StrategyPositionError(ValueError):
    """Raised when a strategy attempts to sell inventory owned by another strategy."""


@dataclass(frozen=True)
class NormalizedExecution:
    market: str
    order_no: str
    side: str
    symbol: str
    exchange: str
    currency: str
    cumulative_qty: Decimal
    cumulative_amount: Decimal
    avg_price: Decimal
    executed_at: datetime
    fee_total: Decimal | None
    tax_total: Decimal | None
    raw: dict[str, Any]


def _decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        return Decimal(text)
    except (InvalidOperation, ValueError):
        return None


def _first(row: dict[str, Any], *names: str) -> Any:
    for name in names:
        value = row.get(name)
        if value is not None and str(value).strip() != "":
            return value
    return None


def _first_decimal(row: dict[str, Any], *names: str) -> Decimal | None:
    return _decimal(_first(row, *names))


def _normalize_side(value: Any) -> str:
    text = str(value or "").strip().upper()
    if text in {"01", "1", "SELL", "S", "매도"}:
        return "sell"
    if text in {"02", "2", "BUY", "B", "매수"}:
        return "buy"
    return ""


def _execution_time(row: dict[str, Any]) -> datetime:
    date_text = str(
        _first(row, "ord_dt", "dmst_ord_dt", "trad_dt", "trd_dt", "date") or ""
    ).replace("-", "")
    time_text = str(
        _first(row, "ord_tmd", "ccld_tmd", "trad_tmd", "trd_tmd", "time") or ""
    ).replace(":", "")
    if len(date_text) == 8:
        time_text = time_text.zfill(6)[:6] if time_text else "000000"
        try:
            return datetime.strptime(date_text + time_text, "%Y%m%d%H%M%S").replace(
                tzinfo=KST
            )
        except ValueError:
            pass
    return datetime.now(KST)


def normalize_execution_row(
    raw_row: dict[str, Any], market: str
) -> NormalizedExecution | None:
    """Normalize domestic/overseas KIS execution rows into cumulative fill data."""

    row = {str(key).lower(): value for key, value in raw_row.items()}
    normalized_market = str(market or "").strip().upper()
    order_no = str(_first(row, "odno", "ord_no", "order_no") or "").strip()
    if not order_no:
        return None

    qty = _first_decimal(
        row,
        "tot_ccld_qty",
        "ft_ccld_qty",
        "ccld_qty",
        "tot_fill_qty",
        "filled_qty",
    )
    if qty is None or qty <= ZERO:
        return None

    price = _first_decimal(
        row,
        "avg_prvs",
        "ft_ccld_unpr3",
        "ovrs_ccld_unpr",
        "ccld_unpr",
        "avg_price",
        "fill_price",
    )
    amount = _first_decimal(
        row,
        "tot_ccld_amt",
        "ft_ccld_amt3",
        "ccld_amt",
        "tot_fill_amt",
        "filled_amount",
    )
    if amount is None and price is not None:
        amount = qty * price
    if price is None and amount is not None:
        price = amount / qty
    if price is None or amount is None or price < ZERO or amount < ZERO:
        return None

    side = _normalize_side(
        _first(
            row,
            "sll_buy_dvsn_cd",
            "sll_buy_dvsn_name",
            "trad_dvsn_name",
            "side",
        )
    )
    symbol = str(
        _first(row, "pdno", "ovrs_pdno", "item_cd", "symbol", "ticker") or ""
    ).strip().upper()
    exchange = str(
        _first(
            row,
            "ovrs_excg_cd",
            "excg_id_dvsn_cd",
            "tr_mket_name",
            "exchange",
        )
        or ""
    ).strip().upper()
    currency = str(
        _first(row, "tr_crcy_cd", "crcy_cd", "currency")
        or ("KRW" if normalized_market == "KR" else "USD")
    ).strip().upper()
    fee_total = _first_decimal(
        row,
        "tot_fee",
        "frcr_fee",
        "smtl_fee",
        "tot_cmsn",
        "cmsn",
        "fee",
    )
    tax_total = _first_decimal(row, "tot_tax", "tr_tax", "tax")

    return NormalizedExecution(
        market=normalized_market,
        order_no=order_no,
        side=side,
        symbol=symbol,
        exchange=exchange,
        currency=currency,
        cumulative_qty=qty,
        cumulative_amount=amount,
        avg_price=price,
        executed_at=_execution_time(row),
        fee_total=fee_total,
        tax_total=tax_total,
        raw=raw_row,
    )


def normalize_execution_payload(payload: Any, market: str) -> list[NormalizedExecution]:
    if isinstance(payload, list):
        rows = payload
    elif isinstance(payload, dict):
        rows = payload.get("output1") or payload.get("output") or payload.get("data") or []
        if isinstance(rows, dict):
            rows = [rows]
    else:
        rows = []
    normalized: list[NormalizedExecution] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        item = normalize_execution_row(row, market)
        if item is not None:
            normalized.append(item)
    return normalized


def account_fill_sequence(
    fills: Iterable[dict[str, Any]],
) -> tuple[list[dict[str, Decimal]], dict[str, Decimal]]:
    """Calculate strategy-owned inventory and net realized P/L in execution order."""

    position_qty = ZERO
    position_cost = ZERO
    results: list[dict[str, Decimal]] = []
    for fill in fills:
        side = str(fill["side"]).lower()
        qty = _decimal(fill["qty"]) or ZERO
        price = _decimal(fill["price"]) or ZERO
        fee = _decimal(fill.get("fee")) or ZERO
        tax = _decimal(fill.get("tax")) or ZERO
        gross = _decimal(fill.get("gross_amount"))
        if gross is None:
            gross = qty * price
        if qty <= ZERO:
            raise ValueError("fill quantity must be positive")

        if side == "buy":
            allocated_cost = ZERO
            net_proceeds = ZERO
            realized_pnl = ZERO
            position_qty += qty
            position_cost += gross + fee + tax
        elif side == "sell":
            if qty > position_qty:
                raise StrategyPositionError(
                    f"strategy inventory shortage: sell {qty}, available {position_qty}"
                )
            if qty == position_qty:
                allocated_cost = position_cost
            else:
                allocated_cost = position_cost * qty / position_qty
            net_proceeds = gross - fee - tax
            realized_pnl = net_proceeds - allocated_cost
            position_qty -= qty
            position_cost -= allocated_cost
            if position_qty == ZERO:
                position_cost = ZERO
        else:
            raise ValueError(f"unknown fill side: {side}")

        results.append(
            {
                "allocated_cost": allocated_cost,
                "net_proceeds": net_proceeds,
                "realized_pnl": realized_pnl,
            }
        )

    avg_cost = position_cost / position_qty if position_qty else ZERO
    return results, {
        "quantity": position_qty,
        "cost_basis": position_cost,
        "avg_cost": avg_cost,
    }


def ensure_live_accounting_schema(cur: Any) -> None:
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS kis_order_ledger (
            id BIGSERIAL PRIMARY KEY,
            idempotency_key TEXT NOT NULL UNIQUE,
            market TEXT NOT NULL,
            environment TEXT NOT NULL,
            strategy TEXT NOT NULL,
            side TEXT NOT NULL,
            symbol TEXT NOT NULL,
            quantity NUMERIC(20,8) NOT NULL,
            requested_price NUMERIC(18,6) NOT NULL,
            requested_notional NUMERIC(18,6) NOT NULL,
            status TEXT NOT NULL,
            kis_order_no TEXT,
            kis_organization_no TEXT,
            request JSONB NOT NULL DEFAULT '{}'::jsonb,
            response JSONB NOT NULL DEFAULT '{}'::jsonb,
            error TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    cur.execute("ALTER TABLE kis_order_ledger ADD COLUMN IF NOT EXISTS exchange TEXT NOT NULL DEFAULT ''")
    cur.execute("ALTER TABLE kis_order_ledger ADD COLUMN IF NOT EXISTS currency TEXT NOT NULL DEFAULT ''")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS kis_fill_ledger (
            id BIGSERIAL PRIMARY KEY,
            order_ledger_id BIGINT NOT NULL REFERENCES kis_order_ledger(id) ON DELETE CASCADE,
            fill_key TEXT NOT NULL UNIQUE,
            environment TEXT NOT NULL,
            market TEXT NOT NULL,
            strategy TEXT NOT NULL,
            side TEXT NOT NULL,
            symbol TEXT NOT NULL,
            exchange TEXT NOT NULL DEFAULT '',
            currency TEXT NOT NULL DEFAULT '',
            executed_at TIMESTAMPTZ NOT NULL,
            quantity NUMERIC NOT NULL,
            price NUMERIC NOT NULL,
            gross_amount NUMERIC NOT NULL,
            fee NUMERIC NOT NULL DEFAULT 0,
            tax NUMERIC NOT NULL DEFAULT 0,
            fee_source TEXT NOT NULL DEFAULT 'estimated',
            cumulative_qty NUMERIC NOT NULL,
            cumulative_amount NUMERIC NOT NULL,
            cumulative_fee NUMERIC NOT NULL DEFAULT 0,
            cumulative_tax NUMERIC NOT NULL DEFAULT 0,
            allocated_cost NUMERIC NOT NULL DEFAULT 0,
            net_proceeds NUMERIC NOT NULL DEFAULT 0,
            realized_pnl NUMERIC NOT NULL DEFAULT 0,
            raw JSONB NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )
    cur.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_kis_fill_strategy_symbol
        ON kis_fill_ledger(environment, market, strategy, symbol, exchange, executed_at, id)
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS kis_strategy_positions (
            environment TEXT NOT NULL,
            market TEXT NOT NULL,
            strategy TEXT NOT NULL,
            symbol TEXT NOT NULL,
            exchange TEXT NOT NULL DEFAULT '',
            currency TEXT NOT NULL DEFAULT '',
            quantity NUMERIC NOT NULL,
            avg_cost NUMERIC NOT NULL,
            cost_basis NUMERIC NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY(environment, market, strategy, symbol, exchange)
        )
        """
    )


class LiveStrategyLedger:
    def __init__(self, db_url: str | None = None) -> None:
        value = db_url or os.getenv("DATABASE_URL", "")
        if not value:
            raise ValueError("DATABASE_URL is not configured")
        parsed = urlparse(value)
        self.conn = pg8000.dbapi.connect(
            user=parsed.username,
            password=parsed.password,
            host=parsed.hostname,
            port=parsed.port or 5432,
            database=parsed.path.lstrip("/"),
        )
        self.conn.autocommit = False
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

    @staticmethod
    def _rate(market: str, side: str, kind: str) -> Decimal:
        key = f"KIS_{market.upper()}_{side.upper()}_{kind.upper()}_RATE"
        return _decimal(os.getenv(key, "0")) or ZERO

    @staticmethod
    def _canonical_decimal(value: Decimal) -> str:
        return format(value.normalize(), "f")

    def available_quantity(
        self,
        *,
        environment: str,
        market: str,
        strategy: str,
        symbol: str,
        exchange: str = "",
    ) -> Decimal:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT COALESCE(SUM(quantity), 0)
                FROM kis_strategy_positions
                WHERE environment=%s AND market=%s AND strategy=%s AND symbol=%s
                  AND (%s='' OR exchange=%s)
                """,
                (
                    environment,
                    market.upper(),
                    strategy,
                    symbol.upper(),
                    exchange.upper(),
                    exchange.upper(),
                ),
            )
            return _decimal(cur.fetchone()[0]) or ZERO
        finally:
            cur.close()

    def reconcile_payload(
        self, payload: Any, *, market: str, environment: str
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "market": market.upper(),
            "environment": environment,
            "received": 0,
            "inserted": 0,
            "duplicates": 0,
            "fee_updates": 0,
            "unmatched": [],
            "errors": [],
        }
        rows = normalize_execution_payload(payload, market)
        result["received"] = len(rows)
        for execution in rows:
            try:
                status = self.record_execution(execution, environment=environment)
                if status == "unmatched":
                    result["unmatched"].append(execution.order_no)
                elif status in result:
                    result[status] += 1
            except Exception as exc:
                result["errors"].append(
                    {"order_no": execution.order_no, "error": str(exc)}
                )
        result["unmatched"] = sorted(set(result["unmatched"]))
        return result

    def record_execution(
        self, execution: NormalizedExecution, *, environment: str
    ) -> str:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT id, strategy, side, symbol, quantity, exchange, currency
                FROM kis_order_ledger
                WHERE environment=%s AND market=%s
                  AND (
                    kis_order_no=%s
                    OR LTRIM(COALESCE(kis_order_no, ''), '0')=LTRIM(%s, '0')
                  )
                ORDER BY id DESC
                LIMIT 1
                FOR UPDATE
                """,
                (
                    environment,
                    execution.market,
                    execution.order_no,
                    execution.order_no,
                ),
            )
            order = cur.fetchone()
            if order is None:
                self.conn.rollback()
                return "unmatched"

            order_id, strategy, side, symbol, requested_qty, exchange, currency = order
            side = str(side).lower()
            symbol = str(symbol).upper()
            exchange = str(exchange or execution.exchange or "").upper()
            currency = str(
                currency
                or execution.currency
                or ("KRW" if execution.market == "KR" else "USD")
            ).upper()
            if execution.side and execution.side != side:
                raise ValueError(
                    f"execution side mismatch for order {execution.order_no}: "
                    f"ledger={side}, KIS={execution.side}"
                )
            if execution.symbol and execution.symbol != symbol:
                raise ValueError(
                    f"execution symbol mismatch for order {execution.order_no}: "
                    f"ledger={symbol}, KIS={execution.symbol}"
                )

            cur.execute(
                """
                SELECT cumulative_qty, cumulative_amount, cumulative_fee, cumulative_tax
                FROM kis_fill_ledger
                WHERE order_ledger_id=%s
                ORDER BY cumulative_qty DESC, id DESC
                LIMIT 1
                """,
                (order_id,),
            )
            previous = cur.fetchone()
            previous_qty = _decimal(previous[0]) if previous else ZERO
            previous_amount = _decimal(previous[1]) if previous else ZERO
            previous_fee = _decimal(previous[2]) if previous else ZERO
            previous_tax = _decimal(previous[3]) if previous else ZERO
            previous_qty = previous_qty or ZERO
            previous_amount = previous_amount or ZERO
            previous_fee = previous_fee or ZERO
            previous_tax = previous_tax or ZERO

            if execution.cumulative_qty < previous_qty:
                raise ValueError(
                    f"KIS cumulative quantity moved backwards: "
                    f"{execution.cumulative_qty} < {previous_qty}"
                )
            if execution.cumulative_qty == previous_qty:
                if previous_qty == ZERO:
                    self.conn.rollback()
                    return "duplicates"
                changed = self._apply_actual_order_costs_if_present(
                    cur,
                    order_id=order_id,
                    fee_total=execution.fee_total,
                    tax_total=execution.tax_total,
                )
                if changed:
                    self._rebuild_position(
                        cur,
                        environment=environment,
                        market=execution.market,
                        strategy=strategy,
                        symbol=symbol,
                        exchange=exchange,
                        currency=currency,
                    )
                    self.conn.commit()
                    return "fee_updates"
                self.conn.rollback()
                return "duplicates"

            delta_qty = execution.cumulative_qty - previous_qty
            delta_amount = execution.cumulative_amount - previous_amount
            if delta_amount <= ZERO:
                delta_amount = delta_qty * execution.avg_price
            fill_price = delta_amount / delta_qty

            has_actual_cost = (
                execution.fee_total is not None or execution.tax_total is not None
            )
            if has_actual_cost:
                fee = (
                    ZERO
                    if execution.fee_total is not None
                    else delta_amount * self._rate(execution.market, side, "fee")
                )
                tax = (
                    ZERO
                    if execution.tax_total is not None
                    else delta_amount * self._rate(execution.market, side, "tax")
                )
                cumulative_fee = (
                    execution.fee_total
                    if execution.fee_total is not None
                    else previous_fee + fee
                )
                cumulative_tax = (
                    execution.tax_total
                    if execution.tax_total is not None
                    else previous_tax + tax
                )
                fee_source = (
                    "actual"
                    if execution.fee_total is not None and execution.tax_total is not None
                    else "mixed"
                )
            else:
                fee = delta_amount * self._rate(execution.market, side, "fee")
                tax = delta_amount * self._rate(execution.market, side, "tax")
                cumulative_fee = previous_fee + fee
                cumulative_tax = previous_tax + tax
                fee_source = "estimated"

            fill_key = ":".join(
                (
                    environment,
                    execution.market,
                    execution.order_no,
                    self._canonical_decimal(execution.cumulative_qty),
                )
            )
            cur.execute(
                """
                INSERT INTO kis_fill_ledger (
                    order_ledger_id, fill_key, environment, market, strategy,
                    side, symbol, exchange, currency, executed_at,
                    quantity, price, gross_amount, fee, tax, fee_source,
                    cumulative_qty, cumulative_amount, cumulative_fee, cumulative_tax, raw
                ) VALUES (
                    %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                    %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb
                )
                ON CONFLICT(fill_key) DO NOTHING
                """,
                (
                    order_id,
                    fill_key,
                    environment,
                    execution.market,
                    strategy,
                    side,
                    symbol,
                    exchange,
                    currency,
                    execution.executed_at,
                    delta_qty,
                    fill_price,
                    delta_amount,
                    fee,
                    tax,
                    fee_source,
                    execution.cumulative_qty,
                    execution.cumulative_amount,
                    cumulative_fee,
                    cumulative_tax,
                    json.dumps(execution.raw, ensure_ascii=False, default=str),
                ),
            )
            if cur.rowcount == 0:
                self.conn.rollback()
                return "duplicates"

            if has_actual_cost:
                self._apply_actual_order_costs_if_present(
                    cur,
                    order_id=order_id,
                    fee_total=execution.fee_total,
                    tax_total=execution.tax_total,
                    force=True,
                )

            self._rebuild_position(
                cur,
                environment=environment,
                market=execution.market,
                strategy=strategy,
                symbol=symbol,
                exchange=exchange,
                currency=currency,
            )
            order_status = (
                "FILLED"
                if execution.cumulative_qty >= (_decimal(requested_qty) or ZERO)
                else "PARTIALLY_FILLED"
            )
            cur.execute(
                """
                UPDATE kis_order_ledger
                SET status=%s, exchange=%s, currency=%s, updated_at=NOW()
                WHERE id=%s
                """,
                (order_status, exchange, currency, order_id),
            )
            self.conn.commit()
            return "inserted"
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def set_actual_order_costs(
        self,
        *,
        environment: str,
        market: str,
        order_no: str,
        fee: Decimal,
        tax: Decimal = ZERO,
    ) -> None:
        if fee < ZERO or tax < ZERO:
            raise ValueError("fee and tax must be non-negative")
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT id, strategy, symbol, exchange, currency
                FROM kis_order_ledger
                WHERE environment=%s AND market=%s
                  AND (kis_order_no=%s OR LTRIM(COALESCE(kis_order_no,''),'0')=LTRIM(%s,'0'))
                ORDER BY id DESC LIMIT 1 FOR UPDATE
                """,
                (environment, market.upper(), order_no, order_no),
            )
            order = cur.fetchone()
            if order is None:
                raise ValueError(f"order not found: {order_no}")
            order_id, strategy, symbol, exchange, currency = order
            changed = self._apply_actual_order_costs_if_present(
                cur,
                order_id=order_id,
                fee_total=fee,
                tax_total=tax,
                force=True,
            )
            if changed is None:
                raise ValueError(f"order has no fills: {order_no}")
            self._rebuild_position(
                cur,
                environment=environment,
                market=market.upper(),
                strategy=strategy,
                symbol=str(symbol).upper(),
                exchange=str(exchange or "").upper(),
                currency=str(currency or "").upper(),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def _apply_actual_order_costs_if_present(
        self,
        cur: Any,
        *,
        order_id: int,
        fee_total: Decimal | None,
        tax_total: Decimal | None,
        force: bool = False,
    ) -> bool | None:
        if not force and fee_total is None and tax_total is None:
            return False
        cur.execute(
            """
            SELECT id, gross_amount, fee, tax, fee_source
            FROM kis_fill_ledger
            WHERE order_ledger_id=%s
            ORDER BY executed_at, id
            """,
            (order_id,),
        )
        fills = cur.fetchall()
        if not fills:
            return None
        existing_fee = sum((_decimal(row[2]) or ZERO for row in fills), ZERO)
        existing_tax = sum((_decimal(row[3]) or ZERO for row in fills), ZERO)
        target_fee = fee_total if fee_total is not None else existing_fee
        target_tax = tax_total if tax_total is not None else existing_tax
        gross_total = sum((_decimal(row[1]) or ZERO for row in fills), ZERO)
        remaining_fee = target_fee
        remaining_tax = target_tax
        cumulative_fee = ZERO
        cumulative_tax = ZERO
        old_sources = {str(row[4]) for row in fills}
        source = (
            "actual"
            if fee_total is not None and tax_total is not None
            else "actual" if old_sources == {"actual"} else "mixed"
        )
        changed = (
            target_fee != existing_fee
            or target_tax != existing_tax
            or old_sources != {source}
        )
        if not changed:
            return False
        for index, (fill_id, gross_value, _old_fee, _old_tax, _old_source) in enumerate(fills):
            gross = _decimal(gross_value) or ZERO
            if index == len(fills) - 1 or gross_total == ZERO:
                fee = remaining_fee
                tax = remaining_tax
            else:
                fee = target_fee * gross / gross_total
                tax = target_tax * gross / gross_total
                remaining_fee -= fee
                remaining_tax -= tax
            cumulative_fee += fee
            cumulative_tax += tax
            cur.execute(
                """
                UPDATE kis_fill_ledger
                SET fee=%s, tax=%s, fee_source=%s,
                    cumulative_fee=%s, cumulative_tax=%s, updated_at=NOW()
                WHERE id=%s
                """,
                (fee, tax, source, cumulative_fee, cumulative_tax, fill_id),
            )
        return True

    def _rebuild_position(
        self,
        cur: Any,
        *,
        environment: str,
        market: str,
        strategy: str,
        symbol: str,
        exchange: str,
        currency: str,
    ) -> None:
        cur.execute(
            """
            SELECT id, side, quantity, price, gross_amount, fee, tax
            FROM kis_fill_ledger
            WHERE environment=%s AND market=%s AND strategy=%s
              AND symbol=%s AND exchange=%s
            ORDER BY executed_at, id
            """,
            (environment, market, strategy, symbol, exchange),
        )
        rows = cur.fetchall()
        fills = [
            {
                "side": row[1],
                "qty": row[2],
                "price": row[3],
                "gross_amount": row[4],
                "fee": row[5],
                "tax": row[6],
            }
            for row in rows
        ]
        accounting, position = account_fill_sequence(fills)
        for row, calculated in zip(rows, accounting):
            cur.execute(
                """
                UPDATE kis_fill_ledger
                SET allocated_cost=%s, net_proceeds=%s, realized_pnl=%s, updated_at=NOW()
                WHERE id=%s
                """,
                (
                    calculated["allocated_cost"],
                    calculated["net_proceeds"],
                    calculated["realized_pnl"],
                    row[0],
                ),
            )
        if position["quantity"] == ZERO:
            cur.execute(
                """
                DELETE FROM kis_strategy_positions
                WHERE environment=%s AND market=%s AND strategy=%s
                  AND symbol=%s AND exchange=%s
                """,
                (environment, market, strategy, symbol, exchange),
            )
        else:
            cur.execute(
                """
                INSERT INTO kis_strategy_positions (
                    environment, market, strategy, symbol, exchange, currency,
                    quantity, avg_cost, cost_basis, updated_at
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                ON CONFLICT(environment, market, strategy, symbol, exchange)
                DO UPDATE SET currency=EXCLUDED.currency, quantity=EXCLUDED.quantity,
                    avg_cost=EXCLUDED.avg_cost, cost_basis=EXCLUDED.cost_basis,
                    updated_at=NOW()
                """,
                (
                    environment,
                    market,
                    strategy,
                    symbol,
                    exchange,
                    currency,
                    position["quantity"],
                    position["avg_cost"],
                    position["cost_basis"],
                ),
            )

    def summary(
        self, *, environment: str, market: str, fill_limit: int = 200
    ) -> dict[str, Any]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT strategy, currency,
                       COALESCE(SUM(realized_pnl),0) AS realized_pnl,
                       COALESCE(SUM(fee),0) AS fees,
                       COALESCE(SUM(tax),0) AS taxes,
                       COALESCE(SUM(CASE WHEN side='buy' THEN gross_amount ELSE 0 END),0) AS bought,
                       COALESCE(SUM(CASE WHEN side='sell' THEN gross_amount ELSE 0 END),0) AS sold,
                       COUNT(*) AS fill_count,
                       COUNT(*) FILTER (WHERE fee_source<>'actual') AS estimated_cost_fills
                FROM kis_fill_ledger
                WHERE environment=%s AND market=%s
                GROUP BY strategy, currency
                ORDER BY strategy, currency
                """,
                (environment, market.upper()),
            )
            strategy_rows = cur.fetchall()
            cur.execute(
                """
                SELECT strategy, symbol, exchange, currency, quantity, avg_cost, cost_basis, updated_at
                FROM kis_strategy_positions
                WHERE environment=%s AND market=%s
                ORDER BY strategy, symbol, exchange
                """,
                (environment, market.upper()),
            )
            position_rows = cur.fetchall()
            cur.execute(
                """
                SELECT strategy, side, symbol, exchange, currency, executed_at,
                       quantity, price, gross_amount, fee, tax, fee_source,
                       allocated_cost, net_proceeds, realized_pnl, fill_key
                FROM kis_fill_ledger
                WHERE environment=%s AND market=%s
                ORDER BY executed_at DESC, id DESC
                LIMIT %s
                """,
                (environment, market.upper(), max(1, min(int(fill_limit), 1000))),
            )
            fill_rows = cur.fetchall()
        finally:
            cur.close()

        def number(value: Any) -> float:
            return float(_decimal(value) or ZERO)

        return {
            "environment": environment,
            "market": market.upper(),
            "strategies": [
                {
                    "strategy": row[0],
                    "currency": row[1],
                    "realized_pnl": number(row[2]),
                    "fees": number(row[3]),
                    "taxes": number(row[4]),
                    "bought": number(row[5]),
                    "sold": number(row[6]),
                    "fill_count": int(row[7]),
                    "estimated_cost_fills": int(row[8]),
                }
                for row in strategy_rows
            ],
            "positions": [
                {
                    "strategy": row[0],
                    "symbol": row[1],
                    "exchange": row[2],
                    "currency": row[3],
                    "quantity": number(row[4]),
                    "avg_cost": number(row[5]),
                    "cost_basis": number(row[6]),
                    "updated_at": row[7].isoformat() if row[7] else None,
                }
                for row in position_rows
            ],
            "fills": [
                {
                    "strategy": row[0],
                    "side": row[1],
                    "symbol": row[2],
                    "exchange": row[3],
                    "currency": row[4],
                    "executed_at": row[5].isoformat() if row[5] else None,
                    "quantity": number(row[6]),
                    "price": number(row[7]),
                    "gross_amount": number(row[8]),
                    "fee": number(row[9]),
                    "tax": number(row[10]),
                    "fee_source": row[11],
                    "allocated_cost": number(row[12]),
                    "net_proceeds": number(row[13]),
                    "realized_pnl": number(row[14]),
                    "fill_key": row[15],
                }
                for row in fill_rows
            ],
        }
