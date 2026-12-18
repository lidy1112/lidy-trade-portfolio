from __future__ import annotations

import argparse
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_DOWN
from typing import Any
from urllib.parse import urlparse

import pg8000.dbapi

from .collector import fetch_top_sector_symbols
from .config import load_dotenv
from .paper import (
    CASH_RESERVE_FRACTION,
    ENTRY_MIN_MOMENTUM_15M,
    ENTRY_MIN_TREND_60M,
    EXCLUSIVE_SYMBOL_GROUPS,
    KST,
    MAX_HOLD_MINUTES,
    MAX_OPEN_POSITIONS,
    MIN_HOLD_MINUTES,
    MIN_TRADE_NOTIONAL,
    POSITION_TARGET_FRACTION,
    TAKE_PROFIT_PCT,
    TRAILING_STOP_PCT,
    exclusive_candidates,
    is_entry_candidate,
    score_points,
    stop_loss_pct_for,
)


@dataclass
class SimPosition:
    symbol: str
    qty: Decimal
    avg_entry: Decimal
    highest_price: Decimal
    opened_at: datetime


@dataclass
class SimTrade:
    time: datetime
    side: str
    symbol: str
    qty: Decimal
    price: Decimal
    pnl: Decimal | None
    reason: str


@dataclass
class SimCandidate:
    symbol: str
    exchange: str
    signal: str
    score: Decimal
    last: Decimal
    metrics: dict[str, Any] = field(default_factory=dict)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backtest paper trading rules with stored 1-minute bars.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--starting-cash", default="3000")
    parser.add_argument("--symbols", default="SECTOR_GAINERS")
    args = parser.parse_args(argv)

    load_dotenv(args.env_file)
    database_url = os.getenv("DATABASE_URL", "")
    if not database_url:
        print("error: DATABASE_URL is required")
        return 2

    if args.symbols.upper() == "SECTOR_GAINERS":
        rows = fetch_top_sector_symbols()
        symbols = [row["symbol"] for row in rows]
        source = rows[0].get("source") if rows else "SECTOR_GAINERS"
        sector = rows[0].get("sector_group") if rows else "unknown"
    else:
        symbols = [part.strip().upper() for part in args.symbols.replace(" ", ",").split(",") if part.strip()]
        source = "manual"
        sector = "manual"

    bars = load_bars(database_url, symbols)
    if not bars:
        print("error: no bars found for selected symbols")
        return 1

    result = run_backtest(bars, Decimal(args.starting_cash))
    print(f"source={source} sector={sector} symbols={len(symbols)}")
    print(f"period={result['start']} -> {result['end']} minutes={result['steps']}")
    print(f"starting_cash={args.starting_cash}")
    print(f"final_equity={result['equity']:.2f}")
    print(f"pnl={result['pnl']:+.2f}")
    print(f"return_pct={result['return_pct']:+.2f}%")
    print(f"max_drawdown_pct={result['max_drawdown_pct']:.2f}%")
    print(f"trades={len(result['trades'])} open_positions={len(result['positions'])}")
    print("positions=" + ",".join(f"{p.symbol}:{float(p.qty):.4f}@{float(p.avg_entry):.2f}" for p in result["positions"].values()))
    print("recent_trades")
    for trade in result["trades"][-12:]:
        pnl = "" if trade.pnl is None else f" pnl={float(trade.pnl):+.2f}"
        print(f"{trade.time.isoformat()} {trade.side} {trade.symbol} qty={float(trade.qty):.6f} price={float(trade.price):.4f}{pnl} {trade.reason}")
    return 0


def load_bars(database_url: str, symbols: list[str]) -> dict[str, list[dict[str, Any]]]:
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
            """
            SELECT bucket, symbol, exchange, open, high, low, close, volume
            FROM bars_1m
            WHERE symbol = ANY(%s)
            ORDER BY bucket ASC
            """,
            (symbols,),
        )
        bars: dict[str, list[dict[str, Any]]] = {}
        for row in cur.fetchall():
            bars.setdefault(row[1], []).append(
                {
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
            )
        return bars
    finally:
        cur.close()
        conn.close()


def run_backtest(bars: dict[str, list[dict[str, Any]]], starting_cash: Decimal) -> dict[str, Any]:
    by_time: dict[datetime, dict[str, dict[str, Any]]] = {}
    history: dict[str, list[dict[str, Any]]] = {symbol: [] for symbol in bars}
    latest: dict[str, Decimal] = {}
    for symbol, rows in bars.items():
        for row in rows:
            by_time.setdefault(row["ts"], {})[symbol] = row

    cash = starting_cash
    positions: dict[str, SimPosition] = {}
    trades: list[SimTrade] = []
    equity_peak = starting_cash
    max_drawdown = Decimal("0")
    start = min(by_time)
    end = max(by_time)

    for ts in sorted(by_time):
        for symbol, row in by_time[ts].items():
            history[symbol].append(row)
            latest[symbol] = Decimal(str(row["close"]))

        candidates = rank_sim_candidates(history, latest)
        target_candidates = exclusive_candidates([candidate for candidate in candidates if is_entry_candidate(candidate)])[:MAX_OPEN_POSITIONS]
        target_symbols = {candidate.symbol for candidate in target_candidates}

        for symbol, position in list(positions.items()):
            price = latest.get(symbol)
            if price is None:
                continue
            if price > position.highest_price:
                position.highest_price = price
            qty = position.qty
            stop_loss = stop_loss_pct_for(symbol)
            if price <= position.avg_entry * (Decimal("1") - stop_loss):
                cash = sell_position(cash, positions, trades, ts, symbol, qty, price, f"stop-loss -{stop_loss * 100}%")
            elif price <= position.highest_price * (Decimal("1") - TRAILING_STOP_PCT) and position.highest_price > position.avg_entry * (Decimal("1") + TAKE_PROFIT_PCT):
                cash = sell_position(cash, positions, trades, ts, symbol, qty, price, "trailing-stop -0.6%")
            elif price >= position.avg_entry * (Decimal("1") + TAKE_PROFIT_PCT) and qty * price > Decimal("20"):
                cash = sell_position(cash, positions, trades, ts, symbol, qty, price, "take-profit +1.0%")
            elif ts - position.opened_at >= timedelta(minutes=MAX_HOLD_MINUTES):
                cash = sell_position(cash, positions, trades, ts, symbol, qty, price, "max-hold 120m")

        for symbol, position in list(positions.items()):
            if symbol in target_symbols:
                continue
            if ts - position.opened_at < timedelta(minutes=MIN_HOLD_MINUTES):
                continue
            price = latest.get(symbol)
            if price is None:
                continue
            cash = sell_position(cash, positions, trades, ts, symbol, position.qty, price, "rebalance out after cooldown")

        equity = sim_equity(cash, positions, latest)
        target_notional = (equity * POSITION_TARGET_FRACTION).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
        held = set(positions)
        for candidate in target_candidates:
            if len(positions) >= MAX_OPEN_POSITIONS:
                break
            if candidate.symbol in held:
                continue
            price = latest.get(candidate.symbol)
            if price is None:
                continue
            spendable = cash * (Decimal("1") - CASH_RESERVE_FRACTION)
            notional = min(target_notional, spendable).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
            if notional < MIN_TRADE_NOTIONAL:
                break
            qty = (notional / price).quantize(Decimal("0.00000001"), rounding=ROUND_DOWN)
            if qty <= 0:
                continue
            actual = (qty * price).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
            cash -= actual
            positions[candidate.symbol] = SimPosition(candidate.symbol, qty, price, price, ts)
            held.add(candidate.symbol)
            trades.append(SimTrade(ts, "BUY", candidate.symbol, qty, price, None, "filtered entry"))

        equity = sim_equity(cash, positions, latest)
        if equity > equity_peak:
            equity_peak = equity
        drawdown = (equity_peak - equity) / equity_peak * Decimal("100") if equity_peak else Decimal("0")
        if drawdown > max_drawdown:
            max_drawdown = drawdown

    final_equity = sim_equity(cash, positions, latest)
    pnl = final_equity - starting_cash
    return {
        "start": start,
        "end": end,
        "steps": len(by_time),
        "cash": float(cash),
        "equity": float(final_equity),
        "pnl": float(pnl),
        "return_pct": float(pnl / starting_cash * Decimal("100")) if starting_cash else 0.0,
        "max_drawdown_pct": float(max_drawdown),
        "trades": trades,
        "positions": positions,
        "latest": latest,
    }


def rank_sim_candidates(history: dict[str, list[dict[str, Any]]], latest: dict[str, Decimal]) -> list[SimCandidate]:
    candidates = []
    for symbol, rows in history.items():
        if symbol not in latest:
            continue
        points = recent_history_points(rows, minutes=60)
        metrics = score_points(points)
        if metrics.get("last") is None:
            continue
        payload = {"symbol": symbol, "exchange": "YAHOO", "points": len(points), **metrics}
        candidates.append(SimCandidate(symbol, "YAHOO", str(metrics["signal"]), Decimal(str(metrics["score"])), Decimal(str(metrics["last"])), payload))
    return sorted(candidates, key=sim_candidate_sort_key, reverse=True)


def sim_candidate_sort_key(candidate: SimCandidate) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    trend = Decimal(str(candidate.metrics.get("trend_60m") or -999))
    momentum = Decimal(str(candidate.metrics.get("momentum_15m") or -999))
    momentum_5m = Decimal(str(candidate.metrics.get("momentum_5m") or -999))
    volume_spike = Decimal(str(candidate.metrics.get("volume_spike") or 0))
    return momentum_5m + volume_spike * Decimal("0.20"), momentum, trend, candidate.score


def recent_history_points(points: list[dict[str, Any]], minutes: int) -> list[dict[str, Any]]:
    if not points:
        return []
    cutoff = points[-1]["ts"] - timedelta(minutes=minutes)
    return [point for point in points if point["ts"] >= cutoff]


def sell_position(cash: Decimal, positions: dict[str, SimPosition], trades: list[SimTrade], ts: datetime, symbol: str, qty: Decimal, price: Decimal, reason: str) -> Decimal:
    position = positions[symbol]
    qty = min(qty, position.qty).quantize(Decimal("0.00000001"), rounding=ROUND_DOWN)
    if qty <= 0:
        return cash
    notional = (qty * price).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
    pnl = ((price - position.avg_entry) * qty).quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
    position.qty = (position.qty - qty).quantize(Decimal("0.00000001"), rounding=ROUND_DOWN)
    if position.qty <= Decimal("0.00000001"):
        positions.pop(symbol, None)
    trades.append(SimTrade(ts, "SELL", symbol, qty, price, pnl, reason))
    return cash + notional


def sim_equity(cash: Decimal, positions: dict[str, SimPosition], latest: dict[str, Decimal]) -> Decimal:
    equity = cash
    for symbol, position in positions.items():
        equity += position.qty * latest.get(symbol, position.avg_entry)
    return equity


if __name__ == "__main__":
    raise SystemExit(main())
