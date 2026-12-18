from __future__ import annotations

import argparse
import json
import os
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_DOWN
from typing import Any
from urllib.parse import urlparse

import pg8000.dbapi

from .config import load_dotenv
from .paper import (
    ALL_STRATEGIES,
    CASH_RESERVE_FRACTION,
    DAYBAN_STOP_COUNT,
    DAYBAN_STOP_WINDOW_MINUTES,
    EXCLUSIVE_SYMBOL_GROUPS,
    HIGH_RISK_CUSTOM_SYMBOLS,
    HIGH_RISK_TARGET_FRACTION,
    KR_STRATEGIES,
    MIN_TRADE_NOTIONAL,
    PROTECTED_STRATEGY_NAME,
    REENTRY_COOLDOWN_MINUTES,
    STRATEGIES,
    Candidate,
    StrategyConfig,
    candidate_sort_key,
    entry_reason,
    is_entry_candidate,
    paper_liquidation_required,
    paper_trading_allowed,
    position_is_rising,
    score_points,
    stop_loss_pct_for,
    strategy_metrics,
)


@dataclass
class Position:
    symbol: str
    exchange: str
    qty: Decimal
    avg_entry: Decimal
    highest_price: Decimal
    opened_at: datetime
    metrics: dict[str, Any]


@dataclass
class ReplayAccount:
    strategy: StrategyConfig
    starting_cash: Decimal
    cash: Decimal
    positions: dict[str, Position] = field(default_factory=dict)
    trades: list[tuple[Any, ...]] = field(default_factory=list)
    snapshots: list[tuple[Any, ...]] = field(default_factory=list)
    realized_pnl: Decimal = Decimal("0")
    cooldown_until: dict[str, datetime] = field(default_factory=dict)
    stop_events: dict[str, deque[datetime]] = field(default_factory=lambda: defaultdict(deque))
    day_bans: set[tuple[str, Any]] = field(default_factory=set)

    def equity(self, latest: dict[str, Decimal]) -> Decimal:
        return self.cash + sum(
            (position.qty * latest.get(symbol, position.avg_entry) for symbol, position in self.positions.items()),
            Decimal("0"),
        )

    def guard_blocked(self, symbol: str, ts: datetime) -> bool:
        if self.strategy.name != PROTECTED_STRATEGY_NAME:
            return False
        return ts < self.cooldown_until.get(symbol, ts) or (symbol, ts.date()) in self.day_bans

    def record_stop(self, symbol: str, ts: datetime) -> None:
        if self.strategy.name != PROTECTED_STRATEGY_NAME:
            return
        self.cooldown_until[symbol] = ts + timedelta(minutes=REENTRY_COOLDOWN_MINUTES)
        events = self.stop_events[symbol]
        events.append(ts)
        cutoff = ts - timedelta(minutes=DAYBAN_STOP_WINDOW_MINUTES)
        while events and events[0] < cutoff:
            events.popleft()
        if len(events) >= DAYBAN_STOP_COUNT:
            self.day_bans.add((symbol, ts.date()))

    def sell(self, ts: datetime, symbol: str, price: Decimal, reason: str, metrics: dict[str, Any]) -> None:
        position = self.positions.pop(symbol)
        notional = money(position.qty * price)
        pnl = money((price - position.avg_entry) * position.qty)
        self.cash += notional
        self.realized_pnl += pnl
        self.trades.append(
            (self.strategy.account_id, ts, "SELL", symbol, position.exchange, position.qty, price, notional, self.cash, pnl, reason, payload(metrics))
        )

    def buy(self, ts: datetime, candidate: Candidate, equity: Decimal) -> None:
        fraction = self.strategy.target_fraction
        if self.strategy.name == PROTECTED_STRATEGY_NAME and candidate.symbol in HIGH_RISK_CUSTOM_SYMBOLS:
            fraction = min(fraction, HIGH_RISK_TARGET_FRACTION)
        budget = money(equity * fraction)
        notional = money(min(budget, self.cash * (Decimal("1") - CASH_RESERVE_FRACTION)))
        if notional < MIN_TRADE_NOTIONAL:
            return
        step = Decimal("1") if candidate.symbol.endswith((".KS", ".KQ")) else Decimal("0.00000001")
        qty = (notional / candidate.last).quantize(step, rounding=ROUND_DOWN)
        if qty <= 0:
            return
        actual = money(qty * candidate.last)
        metrics = strategy_metrics(candidate.metrics, self.strategy)
        self.cash -= actual
        self.positions[candidate.symbol] = Position(
            candidate.symbol, candidate.exchange, qty, candidate.last, candidate.last, ts, metrics
        )
        self.trades.append(
            (
                self.strategy.account_id,
                ts,
                "BUY",
                candidate.symbol,
                candidate.exchange,
                qty,
                candidate.last,
                actual,
                self.cash,
                None,
                f"{self.strategy.name}: {entry_reason(candidate)}",
                payload(metrics),
            )
        )

    def snapshot(self, ts: datetime, latest: dict[str, Decimal], top: Candidate | None) -> None:
        position_value = sum(
            (position.qty * latest.get(symbol, position.avg_entry) for symbol, position in self.positions.items()), Decimal("0")
        )
        unrealized = sum(
            (
                (latest.get(symbol, position.avg_entry) - position.avg_entry) * position.qty
                for symbol, position in self.positions.items()
            ),
            Decimal("0"),
        )
        self.snapshots.append(
            (
                self.strategy.account_id,
                ts,
                money(self.cash),
                money(self.cash + position_value),
                money(position_value),
                money(unrealized),
                len(self.positions),
                payload(top.metrics) if top else None,
            )
        )


def money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.000001"), rounding=ROUND_DOWN)


def payload(value: dict[str, Any]) -> str:
    return json.dumps(value, default=str, ensure_ascii=False)


def connect(database_url: str):
    parsed = urlparse(database_url)
    return pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )


def load_bars(conn, market: str) -> dict[datetime, dict[str, dict[str, Any]]]:
    suffix_test = "(symbol LIKE '%.KS' OR symbol LIKE '%.KQ')"
    where = suffix_test if market == "KR" else f"NOT {suffix_test}"
    cur = conn.cursor()
    try:
        cur.execute(
            f"""
            SELECT bucket, symbol, exchange, open, high, low, close, volume
            FROM bars_1m WHERE {where}
            ORDER BY bucket, symbol
            """
        )
        by_time: dict[datetime, dict[str, dict[str, Any]]] = defaultdict(dict)
        for row in cur.fetchall():
            by_time[row[0]][row[1]] = {
                "time": row[0].isoformat(),
                "ts": row[0],
                "symbol": row[1],
                "exchange": row[2],
                "open": float(row[3]),
                "high": float(row[4]),
                "low": float(row[5]),
                "price": float(row[6]),
                "close": float(row[6]),
                "volume": float(row[7]) if row[7] is not None else None,
            }
        return by_time
    finally:
        cur.close()


def candidates_at(
    history: dict[str, deque[dict[str, Any]]], active: set[str], latest: dict[str, Decimal]
) -> list[Candidate]:
    result = []
    for symbol in active:
        metrics = score_points(list(history[symbol]))
        if metrics.get("last") is None:
            continue
        row = history[symbol][-1]
        metrics = {"symbol": symbol, "exchange": row["exchange"], "points": len(history[symbol]), **metrics}
        result.append(
            Candidate(symbol, row["exchange"], str(metrics["signal"]), Decimal(str(metrics["score"])), latest[symbol], metrics)
        )
    return sorted(result, key=candidate_sort_key, reverse=True)


def select_targets(account: ReplayAccount, candidates: list[Candidate], ts: datetime) -> list[Candidate]:
    selected: list[Candidate] = []
    blocked: set[str] = set()
    for candidate in candidates:
        if candidate.symbol in blocked or not is_entry_candidate(candidate, account.strategy) or account.guard_blocked(candidate.symbol, ts):
            continue
        selected.append(candidate)
        for group in EXCLUSIVE_SYMBOL_GROUPS:
            if candidate.symbol in group:
                blocked.update(group - {candidate.symbol})
                break
        if len(selected) >= account.strategy.max_positions:
            break
    return selected


def process_account(
    account: ReplayAccount,
    ts: datetime,
    active: set[str],
    latest: dict[str, Decimal],
    candidates: list[Candidate],
) -> None:
    strategy = account.strategy
    candidate_map = {candidate.symbol: candidate for candidate in candidates}
    top = candidates[0] if candidates else None

    if paper_liquidation_required(ts, strategy):
        for symbol in list(account.positions):
            if symbol in latest:
                close_time = "15:20 KST" if strategy.market == "KR" else "15:50 ET"
                metrics = strategy_metrics(candidate_map.get(symbol).metrics if symbol in candidate_map else {}, strategy)
                account.sell(ts, symbol, latest[symbol], f"{strategy.name}: mandatory close {close_time}", metrics)
        account.snapshot(ts, latest, top)
        return
    if not paper_trading_allowed(ts, strategy):
        return

    targets = select_targets(account, candidates, ts)
    target_symbols = {candidate.symbol for candidate in targets}
    for symbol, position in list(account.positions.items()):
        price = latest.get(symbol)
        if price is None:
            continue
        position.highest_price = max(position.highest_price, price)
        candidate = candidate_map.get(symbol)
        metrics = strategy_metrics(candidate.metrics if candidate else {}, strategy)
        high_gain = position.highest_price / position.avg_entry - Decimal("1")
        stop_pct = stop_loss_pct_for(symbol, strategy)
        reason = None
        stopped = False
        if symbol not in active:
            reason = f"{strategy.name}: universe-out"
        elif strategy.protect_trigger_pct is not None and high_gain >= strategy.protect_trigger_pct and price <= position.avg_entry * (Decimal("1") + strategy.protect_lock_pct):
            reason = f"{strategy.name}: protect-stop +{strategy.protect_lock_pct * 100}%"
        elif price <= position.avg_entry * (Decimal("1") - stop_pct):
            reason, stopped = f"stop-loss -{stop_pct * 100}%", True
        elif strategy.trail_trigger_pct is not None and high_gain >= strategy.trail_trigger_pct and price <= position.highest_price * (Decimal("1") - strategy.trailing_stop_pct):
            reason = f"{strategy.name}: trend-trailing -{strategy.trailing_stop_pct * 100}%"
        elif strategy.take_profit_pct is not None and price <= position.highest_price * (Decimal("1") - strategy.trailing_stop_pct) and position.highest_price > position.avg_entry * (Decimal("1") + strategy.take_profit_pct):
            reason = f"{strategy.name}: trailing-stop -{strategy.trailing_stop_pct * 100}%"
        elif strategy.take_profit_pct is not None and price >= position.avg_entry * (Decimal("1") + strategy.take_profit_pct) and position.qty * price > Decimal("20"):
            reason = f"{strategy.name}: take-profit +{strategy.take_profit_pct * 100}%"
        elif ts - position.opened_at >= timedelta(minutes=strategy.max_hold_minutes) and (not strategy.rebalance_only_when_faded or not position_is_rising(metrics)):
            reason = f"{strategy.name}: max-hold {strategy.max_hold_minutes}m"
        if reason:
            account.sell(ts, symbol, price, reason, metrics)
            if stopped:
                account.record_stop(symbol, ts)

    for symbol, position in list(account.positions.items()):
        if symbol in target_symbols or ts - position.opened_at < timedelta(minutes=strategy.min_hold_minutes):
            continue
        price = latest.get(symbol)
        if price is None:
            continue
        candidate = candidate_map.get(symbol)
        metrics = strategy_metrics(candidate.metrics if candidate else {}, strategy)
        if strategy.rebalance_only_when_faded and position_is_rising(metrics):
            continue
        account.sell(ts, symbol, price, f"{strategy.name}: rebalance out", metrics)

    equity = account.equity(latest)
    for candidate in targets:
        if len(account.positions) >= strategy.max_positions:
            break
        if candidate.symbol not in account.positions and not account.guard_blocked(candidate.symbol, ts):
            account.buy(ts, candidate, equity)
    account.snapshot(ts, latest, top)


def replay(by_time: dict[datetime, dict[str, dict[str, Any]]], strategies: tuple[StrategyConfig, ...], starting_cash: Decimal):
    accounts = [ReplayAccount(strategy, starting_cash, starting_cash) for strategy in strategies]
    history: dict[str, deque[dict[str, Any]]] = defaultdict(deque)
    latest: dict[str, Decimal] = {}
    last_seen: dict[str, datetime] = {}
    for ts in sorted(by_time):
        cutoff = ts - timedelta(minutes=60)
        for symbol, row in by_time[ts].items():
            history[symbol].append(row)
            latest[symbol] = Decimal(str(row["close"]))
            last_seen[symbol] = ts
            while history[symbol] and history[symbol][0]["ts"] < cutoff:
                history[symbol].popleft()
        active = {symbol for symbol, seen in last_seen.items() if seen >= ts - timedelta(minutes=2)}
        candidates = candidates_at(history, active, latest)
        for account in accounts:
            process_account(account, ts, active, latest, candidates)
    return accounts


def persist(conn, accounts: list[ReplayAccount]) -> None:
    ids = [account.strategy.account_id for account in accounts]
    cur = conn.cursor()
    try:
        cur.execute("BEGIN")
        cur.execute("DELETE FROM paper_positions WHERE account_id = ANY(%s)", (ids,))
        cur.execute("DELETE FROM paper_trades WHERE account_id = ANY(%s)", (ids,))
        cur.execute("DELETE FROM paper_equity_snapshots WHERE account_id = ANY(%s)", (ids,))
        for account in accounts:
            cur.execute(
                """
                UPDATE paper_accounts SET starting_cash=%s, cash=%s, realized_pnl=%s,
                    market=%s, currency=%s, created_at=%s, updated_at=%s
                WHERE account_id=%s
                """,
                (
                    account.starting_cash,
                    money(account.cash),
                    money(account.realized_pnl),
                    account.strategy.market,
                    account.strategy.currency,
                    account.snapshots[0][1] if account.snapshots else datetime.now().astimezone(),
                    account.snapshots[-1][1] if account.snapshots else datetime.now().astimezone(),
                    account.strategy.account_id,
                ),
            )
            if account.trades:
                cur.executemany(
                    """
                    INSERT INTO paper_trades
                    (account_id,ts,side,symbol,exchange,qty,price,notional,cash_after,realized_pnl,reason,strategy_snapshot)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                    """,
                    account.trades,
                )
            if account.snapshots:
                cur.executemany(
                    """
                    INSERT INTO paper_equity_snapshots
                    (account_id,ts,cash,equity,position_value,unrealized_pnl,open_positions,top_candidate)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                    """,
                    account.snapshots,
                )
            for position in account.positions.values():
                cur.execute(
                    """
                    INSERT INTO paper_positions
                    (account_id,symbol,exchange,qty,avg_entry,highest_price,opened_at,updated_at,strategy_snapshot)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                    """,
                    (
                        account.strategy.account_id,
                        position.symbol,
                        position.exchange,
                        position.qty,
                        position.avg_entry,
                        position.highest_price,
                        position.opened_at,
                        position.opened_at,
                        payload(position.metrics),
                    ),
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay current rules and replace all paper trading data.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--apply", action="store_true", help="replace paper tables after a successful replay")
    args = parser.parse_args(argv)
    load_dotenv(args.env_file)
    database_url = os.getenv("DATABASE_URL", "")
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    conn = connect(database_url)
    try:
        us = replay(load_bars(conn, "US"), STRATEGIES, Decimal("1000"))
        kr = replay(load_bars(conn, "KR"), KR_STRATEGIES, Decimal("10000000"))
        accounts = us + kr
        for account in accounts:
            equity = account.equity({}) if account.positions else account.cash
            print(
                f"{account.strategy.account_id}: cash={account.cash:.2f} equity={equity:.2f} "
                f"pnl={equity-account.starting_cash:+.2f} trades={len(account.trades)} "
                f"snapshots={len(account.snapshots)} positions={len(account.positions)}"
            )
        if args.apply:
            persist(conn, accounts)
            print("APPLIED")
        else:
            print("DRY RUN (use --apply to replace paper data)")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
