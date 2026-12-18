from __future__ import annotations

import argparse
import json
import os
import signal
import time
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from .client import KISClient, domestic_symbol_code
from .collector import KOREA_FIXED_TARGETS, KST, PostgresSink, Tick, fetch_korea_top_gainers, unique_symbols
from .config import KISConfig, load_dotenv

DOMESTIC_EXECUTION_TR_ID = "H0STCNT0"
EXECUTION_FIELDS = (
    "symbol", "time", "price", "change_sign", "change", "change_pct", "weighted_price",
    "open", "high", "low", "ask", "bid", "volume", "accumulated_volume", "accumulated_value",
    "sell_execution_count", "buy_execution_count", "net_buy_execution_count", "execution_strength",
    "total_sell_qty", "total_buy_qty", "execution_type", "buy_ratio", "previous_volume_ratio",
    "open_time", "open_change_sign", "open_change", "high_time", "high_change_sign", "high_change",
    "low_time", "low_change_sign", "low_change", "business_date", "market_operation_code", "halted",
    "ask_size", "bid_size", "total_ask_size", "total_bid_size", "turnover", "previous_same_time_volume",
    "previous_same_time_volume_ratio", "hour_code", "market_termination_code", "vi_reference_price",
)


@dataclass(frozen=True)
class DomesticExecution:
    ts: datetime
    symbol: str
    price: Decimal
    volume: Decimal | None
    bid: Decimal | None
    ask: Decimal | None
    raw: dict[str, Any]

    def tick(self, stored_symbol: str | None = None) -> Tick:
        return Tick(self.ts, stored_symbol or self.symbol, "KIS", self.price, self.volume, self.bid, self.ask, self.raw)


def parse_execution_message(message: str) -> list[DomesticExecution]:
    parts = message.split("|", 3)
    if len(parts) != 4 or parts[1] != DOMESTIC_EXECUTION_TR_ID:
        return []
    try:
        count = int(parts[2])
    except ValueError:
        return []
    values = parts[3].split("^")
    width = len(EXECUTION_FIELDS)
    executions = []
    for index in range(min(count, len(values) // width)):
        raw = dict(zip(EXECUTION_FIELDS, values[index * width : (index + 1) * width]))
        try:
            ts = datetime.strptime(raw["business_date"] + raw["time"], "%Y%m%d%H%M%S").replace(tzinfo=KST)
            price = Decimal(raw["price"])
        except (ValueError, KeyError):
            continue
        executions.append(
            DomesticExecution(
                ts=ts,
                symbol=raw["symbol"],
                price=price,
                volume=optional_decimal(raw.get("accumulated_volume")),
                bid=optional_decimal(raw.get("bid")),
                ask=optional_decimal(raw.get("ask")),
                raw={**raw, "provider": "KIS WebSocket", "session": "regular"},
            )
        )
    return executions


def optional_decimal(value: Any) -> Decimal | None:
    try:
        return Decimal(str(value)) if value not in (None, "") else None
    except Exception:
        return None


def subscription_message(approval_key: str, symbol: str, subscribe: bool = True) -> str:
    return json.dumps(
        {
            "header": {
                "approval_key": approval_key,
                "custtype": "P",
                "tr_type": "1" if subscribe else "2",
                "content-type": "utf-8",
            },
            "body": {"input": {"tr_id": DOMESTIC_EXECUTION_TR_ID, "tr_key": domestic_symbol_code(symbol)}},
        }
    )


class DomesticWebSocketCollector:
    def __init__(self, config: KISConfig, sink: PostgresSink, symbols: list[str]) -> None:
        self.config = config
        self.client = KISClient(config)
        self.sink = sink
        self.symbol_map = {domestic_symbol_code(symbol): symbol.upper() for symbol in symbols}
        self.symbols = unique_symbols(list(self.symbol_map))
        self.running = True
        self.ws: Any = None

    def stop(self, *_args: Any) -> None:
        self.running = False
        if self.ws:
            self.ws.close()

    def run(self) -> None:
        if self.config.env == "mock":
            raise ValueError("KIS_ENV must be paper or live for WebSocket collection")
        try:
            import websocket
        except ImportError as exc:
            raise RuntimeError("websocket-client is required; install project dependencies first") from exc
        delay = 1
        while self.running:
            approval_key = self.client.websocket_approval_key()
            self.ws = websocket.WebSocketApp(
                self.config.websocket_url,
                on_open=lambda ws: self._on_open(ws, approval_key),
                on_message=self._on_message,
                on_error=lambda _ws, error: print(f"KIS WebSocket error: {error}"),
                on_close=lambda _ws, code, reason: print(f"KIS WebSocket closed code={code} reason={reason}"),
            )
            self.ws.run_forever(ping_interval=30, ping_timeout=10)
            if self.running:
                time.sleep(delay)
                delay = min(delay * 2, 30)

    def _on_open(self, ws: Any, approval_key: str) -> None:
        for symbol in self.symbols:
            ws.send(subscription_message(approval_key, symbol))
            time.sleep(0.05)
        print(f"KIS domestic WebSocket subscribed symbols={len(self.symbols)}")

    def _on_message(self, ws: Any, message: str) -> None:
        if message.startswith("0|"):
            ticks = [execution.tick(self.symbol_map.get(execution.symbol, execution.symbol)) for execution in parse_execution_message(message)]
            self.sink.insert_ticks(ticks)
            return
        try:
            payload = json.loads(message)
        except json.JSONDecodeError:
            return
        if payload.get("header", {}).get("tr_id") == "PINGPONG":
            ws.send(message)
            return
        body = payload.get("body") or {}
        if body.get("rt_cd") not in (None, "0"):
            print(f"KIS subscription error: {body}")


def resolve_symbols(value: str) -> list[str]:
    if value.upper() == "KOREA_TOP_GAINERS30":
        rows = fetch_korea_top_gainers(limit=30) + list(KOREA_FIXED_TARGETS)
        return [row["symbol"] for row in rows]
    return [part.strip() for part in value.replace(" ", ",").split(",") if part.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect KIS domestic real-time executions into PostgreSQL.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--symbols", default="KOREA_TOP_GAINERS30")
    args = parser.parse_args(argv)
    load_dotenv(args.env_file)
    config = KISConfig.from_env(args.env_file)
    database_url = os.getenv("DATABASE_URL", "")
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    sink = PostgresSink(database_url)
    collector = DomesticWebSocketCollector(config, sink, resolve_symbols(args.symbols))
    signal.signal(signal.SIGINT, collector.stop)
    signal.signal(signal.SIGTERM, collector.stop)
    try:
        collector.run()
    finally:
        sink.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
