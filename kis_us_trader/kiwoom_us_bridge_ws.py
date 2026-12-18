from __future__ import annotations

import argparse
import json
import os
import queue
import re
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from .collector import (
    FORCED_US_EXCHANGES,
    FORCED_US_TARGET_SYMBOLS,
    KST,
    PostgresSink,
    Tick,
    US_WATCH_ONLY_SYMBOLS,
    fetch_sp500_constituents,
)
from .config import load_dotenv
from .kiwoom_bridge_ws import KiwoomBridgeError, KiwoomWindowsBridgeCollector, auth_message


DEFAULT_BRIDGE_URL = "ws://127.0.0.1:8766"
DEFAULT_TOKEN_FILE = ".secrets/kiwoom/us_bridge_token.txt"
DEFAULT_STATUS_FILE = "logs/us-kiwoom-ws-status.json"
BRIDGE_PROTOCOL_VERSION = 2
BRIDGE_EXCHANGE = "KIWOOM_US"
MAX_BRIDGE_SYMBOLS = 200
VALID_EXCHANGES = {"ND", "NY", "NA"}


def bridge_token() -> str:
    direct = os.getenv("KIWOOM_US_BRIDGE_TOKEN", "").strip()
    if direct:
        return direct
    path = Path(os.getenv("KIWOOM_US_BRIDGE_TOKEN_FILE", DEFAULT_TOKEN_FILE)).expanduser()
    try:
        contents = path.read_text(encoding="utf-8-sig").strip()
    except OSError as exc:
        raise KiwoomBridgeError(f"Kiwoom US bridge token is missing: {path}") from exc
    for value in [contents, *(line.strip() for line in contents.splitlines())]:
        if re.fullmatch(r"[A-Za-z0-9_-]{32,256}", value):
            return value
    raise KiwoomBridgeError(f"Kiwoom US bridge token file has no standalone token: {path}")


def normalize_subscription(value: Any) -> dict[str, str] | None:
    if isinstance(value, dict):
        exchange = str(value.get("exchange") or "").strip().upper()
        symbol = str(value.get("symbol") or "").strip().upper().replace("-", ".")
    else:
        raw = str(value or "").strip().upper()
        if ":" in raw:
            exchange, symbol = raw.split(":", 1)
        else:
            exchange, symbol = "", raw
        symbol = symbol.replace("-", ".")
    if not symbol:
        return None
    if exchange not in VALID_EXCHANGES:
        exchange = FORCED_US_EXCHANGES.get(symbol, "")
    if exchange not in VALID_EXCHANGES:
        return None
    return {"exchange": exchange, "symbol": symbol}


def validate_hello(message: dict[str, Any]) -> list[dict[str, str]]:
    if message.get("type") != "hello":
        raise KiwoomBridgeError("Kiwoom US bridge did not return a hello message")
    version = int(message.get("version") or 0)
    if version != BRIDGE_PROTOCOL_VERSION:
        raise KiwoomBridgeError(f"Unsupported Kiwoom US bridge protocol version: {version}")
    if str(message.get("market") or "US").upper() != "US":
        raise KiwoomBridgeError("Kiwoom US bridge returned a non-US market")
    if message.get("kiwoom_connected") is False:
        raise KiwoomBridgeError("Windows US bridge is running but Kiwoom is disconnected")
    return [row for value in message.get("symbols") or [] if (row := normalize_subscription(value))]


def message_time(message: dict[str, Any]) -> datetime:
    raw = str(message.get("received_at") or "").strip()
    if raw:
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(KST)
        except ValueError:
            pass
    return datetime.now(KST)


def decimal_value(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        return abs(Decimal(str(value).replace(",", "")))
    except (ValueError, ArithmeticError):
        return None


def bridge_trade_tick(message: dict[str, Any]) -> Tick | None:
    if str(message.get("market") or "US").upper() != "US":
        return None
    symbol = str(message.get("symbol") or "").strip().upper().replace("-", ".")
    exchange_code = str(message.get("exchange") or "").strip().upper()
    price = decimal_value(message.get("price"))
    if not symbol or exchange_code not in VALID_EXCHANGES or price is None or price <= 0:
        return None
    sequence = message.get("sequence")
    timestamp = message_time(message)
    if timestamp.microsecond == 0 and isinstance(sequence, int):
        timestamp = timestamp.replace(microsecond=sequence % 1_000_000)
    return Tick(
        ts=timestamp,
        symbol=symbol,
        exchange=BRIDGE_EXCHANGE,
        price=price,
        volume=decimal_value(message.get("trade_volume")),
        bid=decimal_value(message.get("best_bid")),
        ask=decimal_value(message.get("best_ask")),
        raw={
            **message,
            "provider": "Kiwoom US Mock Windows WebSocket",
            "source": "kiwoom_us_windows_bridge",
            "protocol_version": BRIDGE_PROTOCOL_VERSION,
            "exchange_code": exchange_code,
            "session": "regular",
        },
    )


def desired_bridge_universe(limit: int = MAX_BRIDGE_SYMBOLS) -> list[dict[str, str]]:
    requested_limit = max(1, min(limit, MAX_BRIDGE_SYMBOLS))
    desired: list[dict[str, str]] = []
    seen: set[str] = set()

    def add(symbol: str, exchange: str = "") -> None:
        normalized = normalize_subscription({"symbol": symbol, "exchange": exchange})
        if normalized is None or normalized["symbol"] in seen or len(desired) >= requested_limit:
            return
        seen.add(normalized["symbol"])
        desired.append(normalized)

    for symbol in FORCED_US_TARGET_SYMBOLS:
        add(symbol, FORCED_US_EXCHANGES.get(symbol, ""))
    for item in US_WATCH_ONLY_SYMBOLS:
        if ":" in item:
            symbol, exchange = item.split(":", 1)
            add(symbol, exchange)
        else:
            add(item, FORCED_US_EXCHANGES.get(item, ""))
    for row in fetch_sp500_constituents():
        add(str(row.get("symbol") or ""), str(row.get("exchange_code") or ""))
        if len(desired) >= requested_limit:
            break
    return desired


def bridge_preflight(url: str, token: str, timeout: float = 5.0) -> dict[str, Any]:
    try:
        import websocket
    except ImportError as exc:
        raise KiwoomBridgeError("websocket-client is required") from exc
    connection = websocket.create_connection(url, timeout=timeout)
    try:
        connection.send(auth_message(token))
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            message = json.loads(connection.recv())
            if message.get("type") == "error":
                raise KiwoomBridgeError(str(message.get("message") or "authentication failed"))
            if message.get("type") == "hello":
                symbols = validate_hello(message)
                return {
                    "version": int(message.get("version") or 0),
                    "symbols": symbols,
                    "symbol_count": len(symbols),
                    "snapshot_count": int(message.get("snapshot_count") or 0),
                    "dropped_count": int(message.get("dropped_count") or 0),
                    "last_sequence": message.get("last_sequence"),
                }
        raise KiwoomBridgeError("Timed out waiting for Kiwoom US bridge hello")
    finally:
        connection.close()


class KiwoomUSWindowsBridgeCollector(KiwoomWindowsBridgeCollector):
    def __init__(
        self,
        sink: PostgresSink,
        url: str,
        token: str,
        *,
        min_symbols: int = 50,
        max_symbols: int = MAX_BRIDGE_SYMBOLS,
        max_tick_age_seconds: float = 30.0,
        universe_refresh_seconds: float = 300.0,
        status_path: str | Path = DEFAULT_STATUS_FILE,
        queue_size: int = 100_000,
        batch_size: int = 500,
        flush_interval_seconds: float = 0.1,
    ) -> None:
        super().__init__(
            sink,
            url,
            token,
            min_symbols=min_symbols,
            max_tick_age_seconds=max_tick_age_seconds,
            universe_refresh_seconds=universe_refresh_seconds,
            top_gainers_limit=1,
            status_path=status_path,
            queue_size=queue_size,
            batch_size=batch_size,
            flush_interval_seconds=flush_interval_seconds,
        )
        self.max_symbols = max(1, min(max_symbols, MAX_BRIDGE_SYMBOLS))
        self.symbol_map = {}
        self.name_map = {}
        self.pending_desired_symbols: list[dict[str, str]] = []
        self.status_payload.update(
            {
                "market": "US",
                "protocol_version": BRIDGE_PROTOCOL_VERSION,
                "subscription_limit": MAX_BRIDGE_SYMBOLS,
            }
        )
        self._write_status(force=True)

    def _on_message(self, ws: Any, raw_message: str) -> None:
        try:
            message = json.loads(raw_message)
        except json.JSONDecodeError:
            print("Kiwoom US bridge ignored invalid JSON", file=sys.stderr, flush=True)
            return
        message_type = str(message.get("type") or "")
        if message_type == "error":
            if self.authenticated and message.get("request_id") == self.pending_replace_request:
                self.pending_replace_request = ""
                self.pending_desired_symbols = []
                self._write_status(
                    "subscription_error",
                    f"미국 종목 구독 변경 실패: {message.get('message') or 'unknown'}",
                    force=True,
                )
                return
            self._write_status("auth_error", "미국 브리지 인증 실패", force=True, kiwoom_connected=False)
            print(f"Kiwoom US bridge rejected connection: {message.get('message') or message}", file=sys.stderr, flush=True)
            ws.close()
            return
        if message_type == "hello":
            try:
                symbols = validate_hello(message)
            except KiwoomBridgeError as exc:
                print(str(exc), file=sys.stderr, flush=True)
                ws.close()
                return
            self.authenticated = True
            self.pending_desired_symbols = []
            self.bridge_symbols = [f"{row['exchange']}:{row['symbol']}" for row in symbols]
            self.bridge_instance_id = str(message.get("bridge_instance_id") or "")
            self.dropped_count = int(message.get("dropped_count") or 0)
            hello_sequence = message.get("last_sequence")
            self.last_sequence = hello_sequence if isinstance(hello_sequence, int) else None
            connected_at = datetime.now(timezone.utc).isoformat()
            self._write_status(
                "connected",
                f"미국 웹소켓 연결 · {len(symbols)}종목",
                force=True,
                connected_at=connected_at,
                last_heartbeat_at=connected_at,
                subscribed_symbols=len(symbols),
                dropped_count=self.dropped_count,
                bridge_instance_id=self.bridge_instance_id,
                kiwoom_connected=True,
            )
            self._refresh_universe(ws, force=True)
            return
        if message_type == "subscribed":
            if self.pending_replace_request and message.get("request_id") != self.pending_replace_request:
                return
            symbols = [row for value in message.get("symbols") or [] if (row := normalize_subscription(value))]
            # The v2 bridge is allowed to acknowledge only the request ID. In that
            # case the sent replacement is the authoritative subscription set.
            if not symbols:
                symbols = list(self.pending_desired_symbols)
            if len(symbols) < self.min_symbols:
                self._write_status(
                    "subscription_error",
                    f"미국 구독 종목 부족 · {len(symbols)}/{self.min_symbols}",
                    force=True,
                )
                ws.close()
                return
            self.bridge_symbols = [f"{row['exchange']}:{row['symbol']}" for row in symbols]
            self.pending_replace_request = ""
            self.pending_desired_symbols = []
            self._write_status(
                "connected",
                f"미국 웹소켓 연결 · {len(symbols)}종목 구독",
                force=True,
                subscribed_symbols=len(symbols),
                kiwoom_connected=True,
            )
            return
        if message_type == "heartbeat":
            if not self.authenticated:
                return
            if message.get("kiwoom_connected") is False:
                self._write_status(
                    "reconnecting",
                    "Windows 키움 미국 WebSocket 연결 끊김",
                    force=True,
                    kiwoom_connected=False,
                )
                ws.close()
                return
            dropped = int(message.get("dropped_count") or 0)
            if dropped > self.dropped_count:
                print(
                    f"Kiwoom US bridge dropped events increased {self.dropped_count}->{dropped}",
                    file=sys.stderr,
                    flush=True,
                )
            self.dropped_count = max(self.dropped_count, dropped)
            self._write_status(
                "streaming" if self.received_trades else "connected",
                f"미국 실시간 틱 수신 · {self.received_trades:,}건" if self.received_trades else f"미국 웹소켓 연결 · {len(self.bridge_symbols)}종목",
                last_heartbeat_at=datetime.now(timezone.utc).isoformat(),
                subscribed_symbols=len(self.bridge_symbols),
                dropped_count=self.dropped_count,
                sequence_gaps=self.sequence_gaps,
                received_trades=self.received_trades,
                kiwoom_connected=True,
            )
            self._refresh_universe(ws)
            return
        if not self.authenticated or message_type == "snapshot":
            return
        if message_type != "trade":
            return
        sequence = message.get("sequence")
        if isinstance(sequence, int):
            if self.last_sequence is not None:
                if sequence <= self.last_sequence:
                    return
                if sequence != self.last_sequence + 1:
                    self.sequence_gaps += 1
                    print(f"Kiwoom US bridge sequence gap {self.last_sequence}->{sequence}", file=sys.stderr, flush=True)
            self.last_sequence = sequence
        tick = bridge_trade_tick(message)
        if tick is None:
            return
        age = (datetime.now(timezone.utc) - tick.ts.astimezone(timezone.utc)).total_seconds()
        if age > self.max_tick_age_seconds or age < -300:
            print(f"Kiwoom US bridge ignored stale tick symbol={tick.symbol} age={age:.1f}s", file=sys.stderr, flush=True)
            return
        try:
            self.tick_queue.put_nowait(tick)
        except queue.Full:
            self.receiver_dropped_count += 1
            self._write_status(
                "backpressure",
                "미국 실시간 DB 저장 큐 포화 · 재연결",
                force=True,
                queue_depth=self.tick_queue.qsize(),
                receiver_dropped_count=self.receiver_dropped_count,
            )
            ws.close()
            return
        self.received_trades += 1
        depth = self.tick_queue.qsize()
        self.max_queue_depth = max(self.max_queue_depth, depth)
        self._write_status(
            "streaming",
            f"미국 실시간 틱 수신 · {self.received_trades:,}건 · 큐 {depth:,}건",
            last_tick_at=tick.ts.astimezone(timezone.utc).isoformat(),
            last_tick_symbol=tick.symbol,
            received_trades=self.received_trades,
            persisted_trades=self.persisted_trades,
            queue_depth=depth,
            max_queue_depth=self.max_queue_depth,
            receiver_dropped_count=self.receiver_dropped_count,
            sequence_gaps=self.sequence_gaps,
            dropped_count=self.dropped_count,
            subscribed_symbols=len(self.bridge_symbols),
            kiwoom_connected=True,
        )

    def _refresh_universe(self, ws: Any, *, force: bool = False) -> None:
        if self.pending_replace_request:
            return
        current = time.monotonic()
        if not force and current - self.last_universe_refresh < self.universe_refresh_seconds:
            return
        self.last_universe_refresh = current
        try:
            desired = desired_bridge_universe(self.max_symbols)
        except Exception as exc:
            print(f"Kiwoom US bridge universe refresh failed: {exc}", file=sys.stderr, flush=True)
            return
        if len(desired) < self.min_symbols:
            print(f"Kiwoom US bridge universe has only {len(desired)} symbols", file=sys.stderr, flush=True)
            return
        desired_keys = [f"{row['exchange']}:{row['symbol']}" for row in desired]
        if desired_keys == self.bridge_symbols:
            return
        request_id = str(uuid.uuid4())
        self.pending_replace_request = request_id
        self.pending_desired_symbols = list(desired)
        ws.send(
            json.dumps(
                {
                    "type": "replace_symbols",
                    "request_id": request_id,
                    "market": "US",
                    "symbols": desired,
                },
                ensure_ascii=False,
            )
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect Windows Kiwoom US v2 WebSocket trades into PostgreSQL")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--url", default="")
    parser.add_argument("--min-symbols", type=int, default=0)
    parser.add_argument("--max-symbols", type=int, default=0)
    parser.add_argument("--universe-refresh", type=float, default=300.0)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    load_dotenv(args.env_file)
    url = args.url or os.getenv("KIWOOM_US_BRIDGE_URL", DEFAULT_BRIDGE_URL)
    token = bridge_token()
    if args.check:
        result = bridge_preflight(url, token)
        print(
            f"Kiwoom US bridge ready version={result['version']} symbols={result['symbol_count']} "
            f"snapshots={result['snapshot_count']} dropped={result['dropped_count']}"
        )
        return 0
    database_url = os.getenv("DATABASE_URL", "")
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    sink = PostgresSink(database_url)
    collector = KiwoomUSWindowsBridgeCollector(
        sink,
        url,
        token,
        min_symbols=args.min_symbols or int(os.getenv("KIWOOM_US_BRIDGE_MIN_SYMBOLS", "50")),
        max_symbols=args.max_symbols or int(os.getenv("KIWOOM_US_BRIDGE_MAX_SYMBOLS", str(MAX_BRIDGE_SYMBOLS))),
        max_tick_age_seconds=float(os.getenv("KIWOOM_US_BRIDGE_MAX_TICK_AGE_SECONDS", "30")),
        universe_refresh_seconds=args.universe_refresh,
        status_path=os.getenv("KIWOOM_US_BRIDGE_STATUS_FILE", DEFAULT_STATUS_FILE),
        queue_size=int(os.getenv("KIWOOM_US_BRIDGE_QUEUE_SIZE", "100000")),
        batch_size=int(os.getenv("KIWOOM_US_BRIDGE_BATCH_SIZE", "500")),
        flush_interval_seconds=float(os.getenv("KIWOOM_US_BRIDGE_FLUSH_INTERVAL_SECONDS", "0.1")),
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
