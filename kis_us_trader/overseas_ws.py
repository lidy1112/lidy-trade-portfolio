from __future__ import annotations

import argparse
import json
import os
import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .client import KISClient
from .collector import (
    FORCED_LARGECAP_SYMBOLS,
    FORCED_US_EXCHANGES,
    KST,
    PostgresSink,
    Tick,
    US_SINGLE_STOCK_WS_PRIORITY_SYMBOLS,
    resolve_collection_symbols,
    unique_symbols,
)
from .config import KISConfig, load_dotenv


OVERSEAS_EXECUTION_TR_ID = "HDFSCNT0"
OVERSEAS_EXECUTION_FIELDS = (
    "symbol",
    "decimal_places",
    "business_date",
    "local_date",
    "local_time",
    "korea_date",
    "korea_time",
    "open",
    "high",
    "low",
    "price",
    "change_sign",
    "change",
    "change_pct",
    "bid",
    "ask",
    "bid_size",
    "ask_size",
    "execution_volume",
    "accumulated_volume",
    "accumulated_value",
    "sell_execution_volume",
    "buy_execution_volume",
    "execution_strength",
    "market_type",
)

US_EASTERN = ZoneInfo("America/New_York")
MAX_KIS_WEBSOCKET_REGISTRATIONS = 41
DEFAULT_MAX_QUOTE_SUBSCRIPTIONS = 40  # Keep one registration available for fill notices.
DEFAULT_PRIORITY_SYMBOLS = tuple(FORCED_LARGECAP_SYMBOLS) + tuple(US_SINGLE_STOCK_WS_PRIORITY_SYMBOLS) + (
    "SKHY",
    "NVDA",
    "AAPL",
    "MSFT",
    "AMZN",
    "META",
    "GOOGL",
    "AVGO",
    "TSLA",
)

MARKET_ALIASES = {
    "ND": "NAS",
    "NAS": "NAS",
    "NASD": "NAS",
    "NASDAQ": "NAS",
    "NY": "NYS",
    "NYS": "NYS",
    "NYSE": "NYS",
    "NA": "AMS",
    "AMS": "AMS",
    "AMEX": "AMS",
}


@dataclass(frozen=True)
class OverseasSubscription:
    symbol: str
    market: str

    @property
    def wire_symbol(self) -> str:
        return self.symbol.replace(".", "/")

    @property
    def key(self) -> str:
        return f"D{self.market}{self.wire_symbol}"


@dataclass(frozen=True)
class OverseasExecution:
    ts: datetime
    symbol: str
    price: Decimal
    volume: Decimal | None
    bid: Decimal | None
    ask: Decimal | None
    raw: dict[str, Any]

    def tick(self, stored_symbol: str | None = None) -> Tick:
        return Tick(
            self.ts,
            stored_symbol or self.symbol,
            "KIS_US",
            self.price,
            self.volume,
            self.bid,
            self.ask,
            self.raw,
        )


def optional_decimal(value: Any) -> Decimal | None:
    try:
        return Decimal(str(value)) if value not in (None, "") else None
    except Exception:
        return None


def normalize_symbol(value: str) -> str:
    return value.strip().upper().replace("/", ".").replace("-", ".")


def normalize_market(value: str, default: str = "NAS") -> str:
    normalized = MARKET_ALIASES.get(value.strip().upper() or default.strip().upper())
    if normalized is None:
        raise ValueError(f"Unsupported US exchange code: {value or default}")
    return normalized


def split_subscription_item(item: str, default_market: str = "NAS") -> OverseasSubscription:
    normalized = item.strip().upper()
    symbol, separator, market = normalized.rpartition(":")
    if not separator or market not in MARKET_ALIASES:
        symbol, market = normalized, default_market
    return OverseasSubscription(normalize_symbol(symbol), normalize_market(market, default_market))


def select_subscriptions(
    items: list[str],
    priorities: list[str] | None = None,
    max_symbols: int = DEFAULT_MAX_QUOTE_SUBSCRIPTIONS,
    default_market: str = "NAS",
) -> list[OverseasSubscription]:
    if not 1 <= max_symbols <= MAX_KIS_WEBSOCKET_REGISTRATIONS:
        raise ValueError(f"max_symbols must be between 1 and {MAX_KIS_WEBSOCKET_REGISTRATIONS}")

    universe = [split_subscription_item(item, default_market) for item in items]
    by_symbol = {target.symbol: target for target in universe}
    ordered: list[OverseasSubscription] = []
    seen: set[str] = set()

    for item in priorities or []:
        requested = split_subscription_item(item, default_market)
        target = by_symbol.get(requested.symbol)
        if target is None:
            continue
        if target.symbol and target.symbol not in seen:
            seen.add(target.symbol)
            ordered.append(target)
    for target in universe:
        if target.symbol and target.symbol not in seen:
            seen.add(target.symbol)
            ordered.append(target)
    return ordered[:max_symbols]


def subscription_message(approval_key: str, target: OverseasSubscription, subscribe: bool = True) -> str:
    return json.dumps(
        {
            "header": {
                "approval_key": approval_key,
                "custtype": "P",
                "tr_type": "1" if subscribe else "2",
                "content-type": "utf-8",
            },
            "body": {"input": {"tr_id": OVERSEAS_EXECUTION_TR_ID, "tr_key": target.key}},
        }
    )


def parse_overseas_execution_message(message: str) -> list[OverseasExecution]:
    parts = message.split("|", 3)
    if len(parts) != 4 or parts[1] != OVERSEAS_EXECUTION_TR_ID:
        return []
    try:
        count = int(parts[2])
    except ValueError:
        return []

    values = parts[3].split("^")
    width = len(OVERSEAS_EXECUTION_FIELDS)
    executions: list[OverseasExecution] = []
    for index in range(min(count, len(values) // width)):
        raw = dict(
            zip(
                OVERSEAS_EXECUTION_FIELDS,
                values[index * width : (index + 1) * width],
            )
        )
        symbol = normalize_symbol(raw.get("symbol", ""))
        price = optional_decimal(raw.get("price"))
        ts = execution_timestamp(raw)
        if not symbol or price is None or price <= 0 or ts is None:
            continue
        session = us_session(raw.get("local_time", ""))
        executions.append(
            OverseasExecution(
                ts=ts,
                symbol=symbol,
                price=price,
                volume=optional_decimal(raw.get("execution_volume")),
                bid=optional_decimal(raw.get("bid")),
                ask=optional_decimal(raw.get("ask")),
                raw={
                    **raw,
                    "provider": "KIS US WebSocket",
                    "session": session,
                    "realtime_tr_id": OVERSEAS_EXECUTION_TR_ID,
                },
            )
        )
    return executions


def execution_timestamp(raw: dict[str, Any]) -> datetime | None:
    korea = parse_wire_datetime(raw.get("korea_date"), raw.get("korea_time"), KST)
    if korea is not None:
        return korea
    local = parse_wire_datetime(raw.get("local_date"), raw.get("local_time"), US_EASTERN)
    return local.astimezone(KST) if local is not None else None


def parse_wire_datetime(date_value: Any, time_value: Any, tz: Any) -> datetime | None:
    date_digits = "".join(character for character in str(date_value or "") if character.isdigit())[:8]
    time_digits = "".join(character for character in str(time_value or "") if character.isdigit())[:6]
    if len(date_digits) != 8 or len(time_digits) != 6:
        return None
    try:
        return datetime.strptime(date_digits + time_digits, "%Y%m%d%H%M%S").replace(tzinfo=tz)
    except ValueError:
        return None


def us_session(local_time: Any) -> str:
    digits = "".join(character for character in str(local_time or "") if character.isdigit())[:6]
    if len(digits) < 4:
        return "unknown"
    minutes = int(digits[:2]) * 60 + int(digits[2:4])
    if 4 * 60 <= minutes < 9 * 60 + 30:
        return "premarket"
    if 9 * 60 + 30 <= minutes < 16 * 60:
        return "regular"
    if 16 * 60 <= minutes < 20 * 60:
        return "afterhours"
    return "overnight"


class OverseasWebSocketCollector:
    def __init__(
        self,
        config: KISConfig,
        sink: PostgresSink,
        subscriptions: list[OverseasSubscription],
        *,
        requested_symbols: int | None = None,
        status_path: str | Path = "logs/kis-us-ws-status.json",
        subscription_delay: float = 0.15,
    ) -> None:
        self.config = config
        self.client = KISClient(config)
        self.sink = sink
        self.subscriptions = subscriptions
        self.requested_symbols = requested_symbols or len(subscriptions)
        self.status_path = Path(status_path).expanduser()
        self.subscription_delay = max(0.1, subscription_delay)
        self.symbol_map = {
            target.symbol: target.symbol for target in subscriptions
        } | {
            target.wire_symbol: target.symbol for target in subscriptions
        }
        self.running = True
        self.ws: Any = None
        self.stop_event = threading.Event()
        self.status_lock = threading.Lock()
        self.status: dict[str, Any] = {
            "provider": "KIS US WebSocket",
            "environment": config.env,
            "state": "starting",
            "detail": "KIS 미국 실시간 시세 수집기 준비 중",
            "requested_symbols": self.requested_symbols,
            "subscribed_symbols": len(subscriptions),
            "subscription_limit": MAX_KIS_WEBSOCKET_REGISTRATIONS,
            "reserved_registrations": max(0, MAX_KIS_WEBSOCKET_REGISTRATIONS - len(subscriptions)),
            "symbols": [target.symbol for target in subscriptions],
            "tick_count": 0,
            "reconnect_count": 0,
            "last_tick_at": None,
            "last_symbol": None,
            "last_error": None,
        }
        self._write_status()

    def stop(self, *_args: Any) -> None:
        self.running = False
        self.stop_event.set()
        self._update_status(state="stopping", detail="수집기 종료 중")
        if self.ws:
            self.ws.close()

    def run(self) -> None:
        if self.config.env != "live":
            self._update_status(
                state="waiting_credentials",
                detail="KIS 해외주식 실시간 시세는 KIS_ENV=live에서만 기동",
            )
            raise ValueError("KIS overseas quote WebSocket HDFSCNT0 requires KIS_ENV=live")
        if not self.subscriptions:
            raise ValueError("At least one KIS US WebSocket subscription is required")
        try:
            import websocket
        except ImportError as exc:
            raise RuntimeError("websocket-client is required; install project dependencies first") from exc

        reconnect_delay = 1.0
        while self.running:
            try:
                self._update_status(state="connecting", detail="KIS 웹소켓 접속 중", connected_at=None)
                approval_key = self.client.websocket_approval_key()
                self.ws = websocket.WebSocketApp(
                    self.config.websocket_url,
                    on_open=lambda ws: self._on_open(ws, approval_key),
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                    on_pong=self._on_pong,
                )
                self.ws.run_forever(ping_interval=30, ping_timeout=10)
                reconnect_delay = 1.0 if self.status.get("connected_at") else min(reconnect_delay * 2, 30.0)
            except Exception as exc:
                self._update_status(state="error", detail=f"웹소켓 오류: {exc}", last_error=str(exc))
                reconnect_delay = min(reconnect_delay * 2, 30.0)
            if self.running:
                reconnect_count = int(self.status.get("reconnect_count") or 0) + 1
                self._update_status(
                    state="reconnecting",
                    detail=f"연결 재시도 대기 {reconnect_delay:.0f}초",
                    reconnect_count=reconnect_count,
                )
                self.stop_event.wait(reconnect_delay)

        self._update_status(state="stopped", detail="KIS 미국 시세 수집기 종료")

    def _on_open(self, ws: Any, approval_key: str) -> None:
        connected_at = datetime.now(KST).isoformat()
        self._update_status(
            state="subscribing",
            detail=f"실시간 시세 {len(self.subscriptions)}종목 등록 중",
            connected_at=connected_at,
            last_error=None,
        )
        for target in self.subscriptions:
            if not self.running:
                return
            ws.send(subscription_message(approval_key, target))
            time.sleep(self.subscription_delay)
        self._update_status(
            state="connected",
            detail=f"웹소켓 연결 되어 시세 대기 중 · {len(self.subscriptions)}종목",
        )
        print(f"KIS US WebSocket subscribed symbols={len(self.subscriptions)}", flush=True)

    def _on_message(self, ws: Any, message: str) -> None:
        if message.startswith("0|"):
            executions = parse_overseas_execution_message(message)
            ticks = [
                execution.tick(self.symbol_map.get(execution.symbol, execution.symbol))
                for execution in executions
            ]
            if ticks:
                self.sink.insert_ticks(ticks, accumulate_bar_volume=True)
                last = ticks[-1]
                self.status["tick_count"] = int(self.status.get("tick_count") or 0) + len(ticks)
                self._update_status(
                    state="streaming",
                    detail=f"실시간 수신 중 · {len(self.subscriptions)}종목 · {last.symbol}",
                    last_tick_at=last.ts.isoformat(),
                    last_symbol=last.symbol,
                )
            return
        try:
            payload = json.loads(message)
        except (json.JSONDecodeError, TypeError):
            return
        if payload.get("header", {}).get("tr_id") == "PINGPONG":
            ws.send(message)
            self._heartbeat()
            return
        body = payload.get("body") or {}
        if body.get("rt_cd") not in (None, "0"):
            error = str(body.get("msg1") or body.get("msg_cd") or body)
            self._update_status(
                state="subscription_error",
                detail=f"실시간 등록 오류: {error}",
                last_error=error,
            )

    def _on_error(self, _ws: Any, error: Any) -> None:
        self._update_status(state="error", detail=f"웹소켓 오류: {error}", last_error=str(error))
        print(f"KIS US WebSocket error: {error}", flush=True)

    def _on_close(self, _ws: Any, code: Any, reason: Any) -> None:
        if self.running:
            self._update_status(
                state="disconnected",
                detail=f"웹소켓 연결 종료 · code={code} · {reason or '-'}",
            )
        print(f"KIS US WebSocket closed code={code} reason={reason}", flush=True)

    def _on_pong(self, _ws: Any, _data: Any) -> None:
        self._heartbeat()

    def _heartbeat(self) -> None:
        state = str(self.status.get("state") or "connected")
        if state not in {"streaming", "connected"}:
            state = "connected"
        self._update_status(state=state)

    def _update_status(self, **changes: Any) -> None:
        with self.status_lock:
            self.status.update(changes)
            self._write_status(locked=True)

    def _write_status(self, *, locked: bool = False) -> None:
        if not locked:
            self.status_lock.acquire()
        try:
            self.status["updated_at"] = datetime.now(KST).isoformat()
            self.status_path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.status_path.with_suffix(self.status_path.suffix + f".{os.getpid()}.tmp")
            temporary.write_text(json.dumps(self.status, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            temporary.replace(self.status_path)
        finally:
            if not locked:
                self.status_lock.release()


def parse_symbol_list(value: str) -> list[str]:
    return unique_symbols([part.strip() for part in value.replace(" ", ",").split(",") if part.strip()])


def default_priority_items() -> list[str]:
    priority_exchanges = FORCED_US_EXCHANGES
    return [
        f"{symbol}:{priority_exchanges[symbol]}" if symbol in priority_exchanges else symbol
        for symbol in DEFAULT_PRIORITY_SYMBOLS
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect KIS US real-time executions into PostgreSQL.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--database-url", default="")
    parser.add_argument("--symbols", default="SP500", help="comma list or SP500 and other collector universes")
    parser.add_argument(
        "--priority-symbols",
        default=os.getenv("KIS_US_WS_PRIORITY_SYMBOLS", ",".join(default_priority_items())),
        help="symbols kept first when the KIS registration limit truncates the universe",
    )
    parser.add_argument("--default-exchange", default="NAS", choices=["NAS", "NYS", "AMS"])
    parser.add_argument(
        "--max-symbols",
        type=int,
        default=int(os.getenv("KIS_US_WS_MAX_SYMBOLS", str(DEFAULT_MAX_QUOTE_SUBSCRIPTIONS))),
    )
    parser.add_argument(
        "--subscription-delay",
        type=float,
        default=float(os.getenv("KIS_US_WS_SUBSCRIPTION_DELAY", "0.15")),
    )
    parser.add_argument(
        "--status-file",
        default=os.getenv("KIS_US_WS_STATUS_FILE", "logs/kis-us-ws-status.json"),
    )
    parser.add_argument("--dry-run", action="store_true", help="resolve subscriptions without credentials or a DB connection")
    args = parser.parse_args(argv)

    load_dotenv(args.env_file)
    configured = parse_symbol_list(args.symbols)
    if not configured:
        raise SystemExit("at least one symbol is required")
    resolved = resolve_collection_symbols(configured)
    priorities = parse_symbol_list(args.priority_symbols)
    subscriptions = select_subscriptions(resolved, priorities, args.max_symbols, args.default_exchange)

    if args.dry_run:
        print(
            json.dumps(
                {
                    "requested_symbols": len(resolved),
                    "subscribed_symbols": len(subscriptions),
                    "registration_limit": MAX_KIS_WEBSOCKET_REGISTRATIONS,
                    "subscriptions": [
                        {"symbol": target.symbol, "market": target.market, "key": target.key}
                        for target in subscriptions
                    ],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    database_url = args.database_url or os.getenv("DATABASE_URL", "")
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    config = KISConfig.from_env(args.env_file)
    sink = PostgresSink(database_url)
    collector = OverseasWebSocketCollector(
        config,
        sink,
        subscriptions,
        requested_symbols=len(resolved),
        status_path=args.status_file,
        subscription_delay=args.subscription_delay,
    )
    signal.signal(signal.SIGINT, collector.stop)
    signal.signal(signal.SIGTERM, collector.stop)
    try:
        collector.run()
    finally:
        sink.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
