from __future__ import annotations

import argparse
import json
import os
import queue
import random
import re
import signal
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from .collector import KOREA_FIXED_TARGETS, KST, PostgresSink, Tick, fetch_korea_top_gainers
from .config import load_dotenv
from .kr_directional import KOREA_DIRECTIONAL_SYMBOLS

DEFAULT_BRIDGE_URL = "ws://127.0.0.1:8765"
DEFAULT_TOKEN_FILE = ".kiwoom-bridge-token"
DEFAULT_STATUS_FILE = "logs/kr-kiwoom-ws-status.json"
BRIDGE_PROTOCOL_VERSION = 1
BRIDGE_EXCHANGE = "KIWOOM"


class KiwoomBridgeError(RuntimeError):
    pass


def bridge_token() -> str:
    direct = os.getenv("KIWOOM_BRIDGE_TOKEN", "").strip()
    if direct:
        return direct
    path = Path(os.getenv("KIWOOM_BRIDGE_TOKEN_FILE", DEFAULT_TOKEN_FILE)).expanduser()
    try:
        contents = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise KiwoomBridgeError(f"Kiwoom bridge token is missing: {path}") from exc
    if not contents:
        raise KiwoomBridgeError(f"Kiwoom bridge token is empty: {path}")
    if re.fullmatch(r"[A-Za-z0-9_-]{32,256}", contents):
        return contents
    for line in contents.splitlines():
        token = line.strip()
        if re.fullmatch(r"[A-Za-z0-9_-]{32,256}", token):
            return token
    raise KiwoomBridgeError(f"Kiwoom bridge token file has no standalone token: {path}")


def auth_message(token: str) -> str:
    return json.dumps({"type": "auth", "token": token})


def decimal_abs(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        return abs(Decimal(str(value).replace(",", "")))
    except (ValueError, ArithmeticError):
        return None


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
    market_time = str(message.get("market_time") or "").strip()
    if len(market_time) == 6 and market_time.isdigit():
        current = datetime.now(KST)
        return current.replace(
            hour=int(market_time[0:2]),
            minute=int(market_time[2:4]),
            second=int(market_time[4:6]),
            microsecond=0,
        )
    return datetime.now(KST)


def database_symbol_map(sink: PostgresSink) -> tuple[dict[str, str], dict[str, str]]:
    symbols: dict[str, str] = {}
    names: dict[str, str] = {}
    for row in sink.latest_ticks(None):
        symbol = str(row.get("symbol") or "").upper()
        if not symbol.endswith((".KS", ".KQ")):
            continue
        code = symbol.split(".", 1)[0]
        symbols[code] = symbol
        if row.get("name"):
            names[code] = str(row["name"])
    for row in KOREA_FIXED_TARGETS:
        code = str(row["code"]).upper()
        symbols[code] = str(row["symbol"]).upper()
        names[code] = str(row.get("name") or "")
    return symbols, names


def bridge_trade_tick(
    message: dict[str, Any],
    symbol_map: dict[str, str],
    name_map: dict[str, str] | None = None,
) -> Tick | None:
    raw_symbol = str(message.get("symbol") or "").strip().upper()
    if not raw_symbol:
        return None
    if raw_symbol.endswith((".KS", ".KQ")):
        stored_symbol = raw_symbol
        code = raw_symbol.split(".", 1)[0]
    else:
        code = raw_symbol
        stored_symbol = symbol_map.get(code, "")
    price = decimal_abs(message.get("price"))
    if not stored_symbol or price is None or price <= 0:
        return None
    sequence = message.get("sequence")
    ts = message_time(message)
    if ts.microsecond == 0 and isinstance(sequence, int):
        ts = ts.replace(microsecond=sequence % 1_000_000)
    trade_volume = decimal_abs(message.get("trade_volume"))
    bid = decimal_abs(message.get("best_bid"))
    ask = decimal_abs(message.get("best_ask"))
    security_name = (name_map or {}).get(code, "")
    return Tick(
        ts=ts,
        symbol=stored_symbol,
        exchange=BRIDGE_EXCHANGE,
        price=price,
        volume=trade_volume,
        bid=bid,
        ask=ask,
        raw={
            **message,
            "provider": "Kiwoom OpenAPI+ OCX Windows WebSocket",
            "protocol_version": BRIDGE_PROTOCOL_VERSION,
            "session": "regular",
            "name": security_name,
            "stk_nm": security_name,
        },
    )


def validate_hello(
    message: dict[str, Any],
    min_symbols: int,
    *,
    allow_symbol_replacement: bool = False,
) -> list[str]:
    if message.get("type") != "hello":
        raise KiwoomBridgeError("Kiwoom bridge did not return a hello message")
    version = int(message.get("version") or 0)
    if version != BRIDGE_PROTOCOL_VERSION:
        raise KiwoomBridgeError(f"Unsupported Kiwoom bridge protocol version: {version}")
    if message.get("kiwoom_connected") is False:
        raise KiwoomBridgeError("Windows bridge is running but Kiwoom OpenAPI+ is disconnected")
    symbols = [str(value).strip().upper() for value in message.get("symbols") or [] if str(value).strip()]
    capabilities = {str(value).strip() for value in message.get("capabilities") or []}
    # Older Windows bridge profiles may start with a small static universe
    # (for example the seven directional ETFs) and advertise
    # ``replace_symbols``.  Accept that initial hello so the Mac collector can
    # immediately replace it with the configured broad universe.  A bridge
    # without replacement support must still satisfy the minimum at connect
    # time; otherwise the strategy would run with incomplete market coverage.
    if len(symbols) < min_symbols and not (
        allow_symbol_replacement and "replace_symbols" in capabilities
    ):
        raise KiwoomBridgeError(
            f"Kiwoom bridge subscribes only {len(symbols)} symbols; at least {min_symbols} are required"
        )
    return symbols


def desired_bridge_universe(
    limit: int = 30,
    *,
    directional_only: bool = False,
) -> tuple[list[str], dict[str, str], dict[str, str]]:
    fixed_rows = [dict(row) for row in KOREA_FIXED_TARGETS]
    if directional_only:
        rows = [
            row
            for row in fixed_rows
            if str(row.get("symbol") or "").strip().upper() in KOREA_DIRECTIONAL_SYMBOLS
        ]
    else:
        rows = fetch_korea_top_gainers(limit=limit) + fixed_rows
    codes: list[str] = []
    symbol_map: dict[str, str] = {}
    name_map: dict[str, str] = {}
    seen: set[str] = set()
    for row in rows:
        symbol = str(row.get("symbol") or "").strip().upper()
        code = str(row.get("code") or symbol.split(".", 1)[0]).strip().upper()
        if len(code) != 6 or not code.isalnum() or not symbol.endswith((".KS", ".KQ")):
            continue
        if code in seen:
            continue
        seen.add(code)
        codes.append(code)
        symbol_map[code] = symbol
        name_map[code] = str(row.get("name") or code)
    return codes, symbol_map, name_map


def bridge_preflight(url: str, token: str, min_symbols: int, timeout: float = 5.0) -> dict[str, Any]:
    try:
        import websocket
    except ImportError as exc:
        raise KiwoomBridgeError("websocket-client is required") from exc
    connection = websocket.create_connection(url, timeout=timeout)
    try:
        connection.send(auth_message(token))
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            raw = connection.recv()
            if not raw:
                continue
            try:
                message = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if message.get("type") == "error":
                raise KiwoomBridgeError(str(message.get("message") or "Kiwoom bridge authentication failed"))
            if message.get("type") == "hello":
                symbols = validate_hello(message, min_symbols)
                return {
                    "version": int(message.get("version") or 0),
                    "symbols": symbols,
                    "symbol_count": len(symbols),
                    "snapshot_count": int(message.get("snapshot_count") or 0),
                    "dropped_count": int(message.get("dropped_count") or 0),
                    "last_sequence": message.get("last_sequence"),
                }
        raise KiwoomBridgeError("Timed out waiting for Kiwoom bridge hello")
    finally:
        connection.close()


class KiwoomWindowsBridgeCollector:
    def __init__(
        self,
        sink: PostgresSink,
        url: str,
        token: str,
        *,
        min_symbols: int = 30,
        max_tick_age_seconds: float = 30.0,
        universe_refresh_seconds: float = 300.0,
        top_gainers_limit: int = 30,
        directional_only: bool = False,
        status_path: str | Path = DEFAULT_STATUS_FILE,
        queue_size: int = 100_000,
        batch_size: int = 500,
        flush_interval_seconds: float = 0.1,
    ) -> None:
        self.sink = sink
        self.url = url
        self.token = token
        self.min_symbols = max(1, min_symbols)
        self.max_tick_age_seconds = max(1.0, max_tick_age_seconds)
        self.universe_refresh_seconds = max(30.0, universe_refresh_seconds)
        self.top_gainers_limit = max(1, top_gainers_limit)
        self.directional_only = directional_only
        # Do not query the entire ticks table during collector startup.  That
        # DISTINCT-ON read can block behind a long-running PostgreSQL query
        # and prevent the WebSocket status from being published at all.  The
        # fixed Korean targets cover the stable mappings; the dynamic
        # universe refresh populates the remaining mappings after hello.
        fixed_targets = [
            row
            for row in KOREA_FIXED_TARGETS
            if not directional_only or str(row["symbol"]).upper() in KOREA_DIRECTIONAL_SYMBOLS
        ]
        self.symbol_map = {
            str(row["code"]).upper(): str(row["symbol"]).upper()
            for row in fixed_targets
        }
        self.name_map = {
            str(row["code"]).upper(): str(row.get("name") or "")
            for row in fixed_targets
        }
        self.running = True
        self.ws: Any = None
        self.authenticated = False
        self.last_sequence: int | None = None
        self.received_trades = 0
        self.sequence_gaps = 0
        self.unknown_symbols: set[str] = set()
        self.bridge_instance_id = ""
        self.bridge_symbols: list[str] = []
        self.capabilities: set[str] = set()
        self.dropped_count = 0
        self.last_universe_refresh = 0.0
        self.pending_replace_request = ""
        self.status_path = Path(status_path).expanduser()
        self.tick_queue: queue.Queue[Tick] = queue.Queue(maxsize=max(1_000, queue_size))
        self.batch_size = max(1, batch_size)
        self.flush_interval_seconds = max(0.01, flush_interval_seconds)
        self.storage_stop = threading.Event()
        self.storage_thread: threading.Thread | None = None
        self.persisted_trades = 0
        self.batch_count = 0
        self.batch_errors = 0
        self.receiver_dropped_count = 0
        self.max_queue_depth = 0
        self._status_lock = threading.Lock()
        self.status_payload: dict[str, Any] = {
            "state": "starting",
            "detail": "Mac 수집기 시작 중",
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "connected_at": None,
            "last_heartbeat_at": None,
            "last_tick_at": None,
            "subscribed_symbols": 0,
            "received_trades": 0,
            "persisted_trades": 0,
            "queue_depth": 0,
            "max_queue_depth": 0,
            "queue_capacity": self.tick_queue.maxsize,
            "batch_size": self.batch_size,
            "batch_count": 0,
            "batch_errors": 0,
            "receiver_dropped_count": 0,
            "sequence_gaps": 0,
            "dropped_count": 0,
            "kiwoom_connected": False,
        }
        self.last_status_write = 0.0
        self._write_status(force=True)

    def _write_status(
        self,
        state: str | None = None,
        detail: str | None = None,
        *,
        force: bool = False,
        **values: Any,
    ) -> None:
        with self._status_lock:
            if state is not None:
                self.status_payload["state"] = state
            if detail is not None:
                self.status_payload["detail"] = detail
            self.status_payload.update(values)
            current = time.monotonic()
            if not force and current - self.last_status_write < 1.0:
                return
            self.status_payload["updated_at"] = datetime.now(timezone.utc).isoformat()
            try:
                self.status_path.parent.mkdir(parents=True, exist_ok=True)
                temporary = self.status_path.with_suffix(self.status_path.suffix + ".tmp")
                temporary.write_text(
                    json.dumps(self.status_payload, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                temporary.replace(self.status_path)
                self.last_status_write = current
            except OSError as exc:
                print(f"Kiwoom bridge status write failed: {exc}", file=sys.stderr, flush=True)

    def stop(self, *_args: Any) -> None:
        self.running = False
        self._write_status("stopping", "수집기 종료 중", force=True)
        if self.ws:
            self.ws.close()

    def run(self) -> None:
        try:
            import websocket
        except ImportError as exc:
            raise KiwoomBridgeError("websocket-client is required") from exc
        # websocket-client otherwise uses an unlimited socket timeout.  If
        # the Windows bridge accepts TCP but never completes the WebSocket
        # handshake, run_forever() can block forever and freeze the status at
        # "connecting".  Bound the handshake/read timeout so the retry loop
        # remains observable and self-healing.
        websocket.setdefaulttimeout(
            max(1.0, float(os.getenv("KIWOOM_BRIDGE_CONNECT_TIMEOUT_SECONDS", "10")))
        )
        retry_delay = 1.0
        self._start_storage_worker()
        try:
            while self.running:
                self.authenticated = False
                self.last_sequence = None
                self.pending_replace_request = ""
                self._write_status(
                    "connecting",
                    "Windows 키움 브리지 연결 중",
                    force=True,
                    kiwoom_connected=False,
                )
                self.ws = websocket.WebSocketApp(
                    self.url,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )
                self.ws.run_forever(ping_interval=20, ping_timeout=10)
                if self.running:
                    wait_seconds = min(retry_delay + random.random(), 30.0)
                    self._write_status(
                        "reconnecting",
                        f"웹소켓 재연결 대기 {wait_seconds:.1f}초",
                        force=True,
                        kiwoom_connected=False,
                    )
                    print(f"Kiwoom bridge reconnect in {wait_seconds:.1f}s", file=sys.stderr, flush=True)
                    time.sleep(wait_seconds)
                    retry_delay = min(retry_delay * 2, 30.0)
        finally:
            self._stop_storage_worker()
            self._write_status(
                "stopped",
                "수집기 중지",
                force=True,
                kiwoom_connected=False,
                queue_depth=self.tick_queue.qsize(),
                persisted_trades=self.persisted_trades,
            )

    def _start_storage_worker(self) -> None:
        if self.storage_thread and self.storage_thread.is_alive():
            return
        self.storage_stop.clear()
        self.storage_thread = threading.Thread(
            target=self._storage_loop,
            name="kiwoom-bridge-db-writer",
            daemon=True,
        )
        self.storage_thread.start()

    def _stop_storage_worker(self) -> None:
        self.storage_stop.set()
        if self.storage_thread:
            self.storage_thread.join(timeout=30.0)
            if self.storage_thread.is_alive():
                self._write_status(
                    "error",
                    "DB 저장 작업 종료 지연",
                    force=True,
                    queue_depth=self.tick_queue.qsize(),
                )

    def _take_batch(self) -> list[Tick]:
        try:
            first = self.tick_queue.get(timeout=self.flush_interval_seconds)
        except queue.Empty:
            return []
        batch = [first]
        deadline = time.monotonic() + self.flush_interval_seconds
        while len(batch) < self.batch_size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                batch.append(self.tick_queue.get(timeout=remaining))
            except queue.Empty:
                break
        return batch

    def _persist_batch(self, batch: list[Tick]) -> bool:
        attempts = 0
        while batch:
            try:
                self.sink.insert_ticks(batch, accumulate_bar_volume=True)
                self.persisted_trades += len(batch)
                self.batch_count += 1
                depth = self.tick_queue.qsize()
                self._write_status(
                    "streaming",
                    f"실시간 틱 저장 · {self.persisted_trades:,}건 · 큐 {depth:,}건",
                    last_persisted_at=datetime.now(timezone.utc).isoformat(),
                    persisted_trades=self.persisted_trades,
                    batch_count=self.batch_count,
                    batch_errors=self.batch_errors,
                    queue_depth=depth,
                    max_queue_depth=self.max_queue_depth,
                    receiver_dropped_count=self.receiver_dropped_count,
                )
                return True
            except Exception as exc:
                attempts += 1
                self.batch_errors += 1
                self._write_status(
                    "storage_error",
                    f"DB 배치 저장 재시도 {attempts}회: {exc}",
                    force=True,
                    batch_errors=self.batch_errors,
                    queue_depth=self.tick_queue.qsize(),
                )
                print(f"Kiwoom bridge batch insert failed attempt={attempts}: {exc}", file=sys.stderr, flush=True)
                if self.storage_stop.is_set() and attempts >= 3:
                    self.receiver_dropped_count += len(batch)
                    return False
                time.sleep(min(0.25 * attempts, 2.0))
        return True

    def _complete_batch(self, batch: list[Tick]) -> None:
        for _tick in batch:
            self.tick_queue.task_done()

    def _storage_loop(self) -> None:
        while not self.storage_stop.is_set() or not self.tick_queue.empty():
            batch = self._take_batch()
            if not batch:
                continue
            try:
                self._persist_batch(batch)
            finally:
                self._complete_batch(batch)

    def _flush_pending_once(self) -> int:
        """Persist one queued batch synchronously (used by checks and tests)."""
        batch: list[Tick] = []
        while len(batch) < self.batch_size:
            try:
                batch.append(self.tick_queue.get_nowait())
            except queue.Empty:
                break
        if not batch:
            return 0
        try:
            self._persist_batch(batch)
        finally:
            self._complete_batch(batch)
        return len(batch)

    def _on_error(self, _ws: Any, error: Any) -> None:
        self._write_status(
            "reconnecting",
            f"웹소켓 오류: {error}",
            force=True,
            kiwoom_connected=False,
        )
        print(f"Kiwoom bridge error: {error}", file=sys.stderr, flush=True)

    def _on_close(self, _ws: Any, code: Any, reason: Any) -> None:
        self._write_status(
            "disconnected" if not self.running else "reconnecting",
            f"웹소켓 종료 code={code} reason={reason}",
            force=True,
            kiwoom_connected=False,
        )
        print(f"Kiwoom bridge closed code={code} reason={reason}", file=sys.stderr, flush=True)

    def _on_open(self, ws: Any) -> None:
        self._write_status("authenticating", "브리지 인증 중", force=True)
        ws.send(auth_message(self.token))

    def _on_message(self, ws: Any, raw_message: str) -> None:
        try:
            message = json.loads(raw_message)
        except json.JSONDecodeError:
            print("Kiwoom bridge ignored invalid JSON", file=sys.stderr, flush=True)
            return
        message_type = str(message.get("type") or "")
        if message_type == "error":
            if self.authenticated and message.get("request_id") == self.pending_replace_request:
                print(
                    f"Kiwoom bridge subscription update failed: {message.get('message') or message}",
                    file=sys.stderr,
                    flush=True,
                )
                self.pending_replace_request = ""
                return
            print(f"Kiwoom bridge rejected connection: {message.get('message') or message}", file=sys.stderr, flush=True)
            ws.close()
            return
        if message_type == "hello":
            try:
                symbols = validate_hello(
                    message,
                    self.min_symbols,
                    allow_symbol_replacement=True,
                )
            except KiwoomBridgeError as exc:
                print(str(exc), file=sys.stderr, flush=True)
                ws.close()
                return
            self.authenticated = True
            dropped = int(message.get("dropped_count") or 0)
            self.dropped_count = dropped
            self.bridge_instance_id = str(message.get("bridge_instance_id") or "")
            self.bridge_symbols = symbols
            self.capabilities = {str(value) for value in message.get("capabilities") or []}
            hello_sequence = message.get("last_sequence")
            self.last_sequence = hello_sequence if isinstance(hello_sequence, int) else None
            connected_at = datetime.now(timezone.utc).isoformat()
            self._write_status(
                "connected",
                f"웹소켓 연결 · {len(symbols)}종목 구독",
                force=True,
                connected_at=connected_at,
                last_heartbeat_at=connected_at,
                subscribed_symbols=len(symbols),
                dropped_count=dropped,
                bridge_instance_id=self.bridge_instance_id,
                kiwoom_connected=message.get("kiwoom_connected", True) is not False,
            )
            print(
                f"Kiwoom bridge connected version={message.get('version')} symbols={len(symbols)} "
                f"snapshots={message.get('snapshot_count') or 0} dropped={dropped}",
                flush=True,
            )
            if dropped:
                print(f"Kiwoom bridge reports dropped_count={dropped}", file=sys.stderr, flush=True)
            self._refresh_universe(ws, force=True)
            return
        if message_type == "subscribed":
            if self.pending_replace_request and message.get("request_id") != self.pending_replace_request:
                return
            symbols = [str(value).strip().upper() for value in message.get("symbols") or []]
            if len(symbols) < self.min_symbols:
                print(
                    f"Kiwoom bridge subscription ACK below minimum: {len(symbols)}",
                    file=sys.stderr,
                    flush=True,
                )
                ws.close()
                return
            self.bridge_symbols = symbols
            self.pending_replace_request = ""
            self._write_status(
                "connected",
                f"웹소켓 연결 · {len(symbols)}종목 구독",
                force=True,
                subscribed_symbols=len(symbols),
                kiwoom_connected=True,
            )
            print(
                f"Kiwoom bridge subscription updated count={len(symbols)} "
                f"added={len(message.get('added') or [])} removed={len(message.get('removed') or [])}",
                flush=True,
            )
            return
        if message_type == "heartbeat":
            if not self.authenticated:
                return
            instance_id = str(message.get("bridge_instance_id") or "")
            if self.bridge_instance_id and instance_id and instance_id != self.bridge_instance_id:
                print("Kiwoom bridge instance changed; reconnecting", file=sys.stderr, flush=True)
                ws.close()
                return
            if message.get("kiwoom_connected") is False:
                self._write_status(
                    "reconnecting",
                    "Windows Kiwoom OpenAPI+ 연결 끊김",
                    force=True,
                    last_heartbeat_at=datetime.now(timezone.utc).isoformat(),
                    kiwoom_connected=False,
                )
                print("Kiwoom OpenAPI+ disconnected; reconnecting bridge client", file=sys.stderr, flush=True)
                ws.close()
                return
            dropped = int(message.get("dropped_count") or 0)
            if dropped > self.dropped_count:
                print(
                    f"Kiwoom bridge dropped events increased {self.dropped_count}->{dropped}",
                    file=sys.stderr,
                    flush=True,
                )
                self.dropped_count = dropped
            heartbeat_at = datetime.now(timezone.utc).isoformat()
            self._write_status(
                "streaming" if self.received_trades else "connected",
                (
                    f"실시간 틱 수신 · {self.received_trades:,}건"
                    if self.received_trades
                    else f"웹소켓 연결 · {len(self.bridge_symbols)}종목 구독"
                ),
                last_heartbeat_at=heartbeat_at,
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
                    print(
                        f"Kiwoom bridge sequence gap {self.last_sequence}->{sequence}",
                        file=sys.stderr,
                        flush=True,
                    )
            self.last_sequence = sequence
        tick = bridge_trade_tick(message, self.symbol_map, self.name_map)
        if tick is None:
            symbol = str(message.get("symbol") or "").upper()
            if symbol and symbol not in self.symbol_map and symbol not in self.unknown_symbols:
                self.unknown_symbols.add(symbol)
                print(f"Kiwoom bridge unknown symbol mapping: {symbol}", file=sys.stderr, flush=True)
            return
        age = (datetime.now(timezone.utc) - tick.ts.astimezone(timezone.utc)).total_seconds()
        if age > self.max_tick_age_seconds or age < -300:
            print(f"Kiwoom bridge ignored stale tick symbol={tick.symbol} age={age:.1f}s", file=sys.stderr, flush=True)
            return
        try:
            self.tick_queue.put_nowait(tick)
        except queue.Full:
            self.receiver_dropped_count += 1
            self._write_status(
                "backpressure",
                "Mac DB 저장 큐 포화 · 재연결",
                force=True,
                queue_depth=self.tick_queue.qsize(),
                receiver_dropped_count=self.receiver_dropped_count,
            )
            print("Kiwoom bridge Mac receive queue full; reconnecting", file=sys.stderr, flush=True)
            if ws is not None:
                ws.close()
            return
        self.received_trades += 1
        queue_depth = self.tick_queue.qsize()
        self.max_queue_depth = max(self.max_queue_depth, queue_depth)
        self._write_status(
            "streaming",
            f"실시간 틱 수신 · {self.received_trades:,}건 · 큐 {queue_depth:,}건",
            last_tick_at=tick.ts.astimezone(timezone.utc).isoformat(),
            last_tick_symbol=tick.symbol,
            received_trades=self.received_trades,
            persisted_trades=self.persisted_trades,
            queue_depth=queue_depth,
            max_queue_depth=self.max_queue_depth,
            receiver_dropped_count=self.receiver_dropped_count,
            sequence_gaps=self.sequence_gaps,
            dropped_count=self.dropped_count,
            subscribed_symbols=len(self.bridge_symbols),
            kiwoom_connected=True,
        )
        if self.received_trades == 1 or self.received_trades % 1000 == 0:
            print(
                f"Kiwoom bridge trades={self.received_trades} latest={tick.symbol} "
                f"price={tick.price} gaps={self.sequence_gaps}",
                flush=True,
            )

    def _refresh_universe(self, ws: Any, *, force: bool = False) -> None:
        if "replace_symbols" not in self.capabilities or self.pending_replace_request:
            return
        current = time.monotonic()
        if not force and current - self.last_universe_refresh < self.universe_refresh_seconds:
            return
        self.last_universe_refresh = current
        try:
            codes, symbols, names = desired_bridge_universe(
                self.top_gainers_limit,
                directional_only=self.directional_only,
            )
        except Exception as exc:
            print(f"Kiwoom bridge universe refresh failed: {exc}", file=sys.stderr, flush=True)
            return
        if len(codes) < self.min_symbols:
            print(
                f"Kiwoom bridge universe refresh ignored: only {len(codes)} symbols",
                file=sys.stderr,
                flush=True,
            )
            return
        self.symbol_map.update(symbols)
        self.name_map.update(names)
        if codes == self.bridge_symbols:
            return
        request_id = str(uuid.uuid4())
        self.pending_replace_request = request_id
        ws.send(
            json.dumps(
                {"type": "replace_symbols", "request_id": request_id, "symbols": codes},
                ensure_ascii=False,
            )
        )
        print(
            f"Kiwoom bridge requested subscription replacement current={len(self.bridge_symbols)} desired={len(codes)}",
            flush=True,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect Windows Kiwoom OpenAPI+ WebSocket trades into PostgreSQL.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--url", default="")
    parser.add_argument("--min-symbols", type=int, default=0)
    parser.add_argument("--top-gainers-limit", type=int, default=30)
    parser.add_argument("--universe-refresh", type=float, default=300.0)
    parser.add_argument(
        "--directional-only",
        action="store_true",
        help="subscribe only to the configured Korean leverage/inverse universe",
    )
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    load_dotenv(args.env_file)
    url = args.url or os.getenv("KIWOOM_BRIDGE_URL", DEFAULT_BRIDGE_URL)
    token = bridge_token()
    min_symbols = args.min_symbols or int(os.getenv("KIWOOM_BRIDGE_MIN_SYMBOLS", "30"))
    if args.check:
        result = bridge_preflight(url, token, min_symbols)
        print(
            f"Kiwoom bridge ready version={result['version']} symbols={result['symbol_count']} "
            f"snapshots={result['snapshot_count']} dropped={result['dropped_count']}"
        )
        return 0
    database_url = os.getenv("DATABASE_URL", "")
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    sink = PostgresSink(database_url)
    collector = KiwoomWindowsBridgeCollector(
        sink,
        url,
        token,
        min_symbols=min_symbols,
        max_tick_age_seconds=float(os.getenv("KIWOOM_BRIDGE_MAX_TICK_AGE_SECONDS", "30")),
        universe_refresh_seconds=args.universe_refresh,
        top_gainers_limit=args.top_gainers_limit,
        directional_only=args.directional_only,
        status_path=os.getenv("KIWOOM_BRIDGE_STATUS_FILE", DEFAULT_STATUS_FILE),
        queue_size=int(os.getenv("KIWOOM_BRIDGE_QUEUE_SIZE", "100000")),
        batch_size=int(os.getenv("KIWOOM_BRIDGE_BATCH_SIZE", "500")),
        flush_interval_seconds=float(os.getenv("KIWOOM_BRIDGE_FLUSH_INTERVAL_SECONDS", "0.1")),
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
