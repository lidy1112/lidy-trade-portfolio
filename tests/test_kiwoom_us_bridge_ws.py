from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from kis_us_trader.kiwoom_bridge_ws import KiwoomBridgeError
from kis_us_trader.kiwoom_us_bridge_ws import (
    BRIDGE_EXCHANGE,
    KiwoomUSWindowsBridgeCollector,
    bridge_token,
    bridge_trade_tick,
    desired_bridge_universe,
    validate_hello,
)


class Sink:
    def __init__(self):
        self.rows = []

    def latest_ticks(self, _symbols):
        return []

    def insert_ticks(self, ticks, **kwargs):
        self.rows.append((list(ticks), kwargs))


class WebSocket:
    def __init__(self):
        self.sent = []
        self.closed = False

    def send(self, message):
        self.sent.append(json.loads(message))

    def close(self):
        self.closed = True


def test_bridge_token_reads_windows_token_file(tmp_path, monkeypatch):
    path = tmp_path / ".kiwoom-us-bridge-token"
    path.write_text("미국 브리지 토큰\n" + "u" * 64 + "\n", encoding="utf-8")
    monkeypatch.delenv("KIWOOM_US_BRIDGE_TOKEN", raising=False)
    monkeypatch.setenv("KIWOOM_US_BRIDGE_TOKEN_FILE", str(path))

    assert bridge_token() == "u" * 64


def test_validate_hello_requires_us_v2_protocol():
    hello = {
        "type": "hello",
        "version": 2,
        "market": "US",
        "kiwoom_connected": True,
        "symbols": [{"exchange": "ND", "symbol": "AAPL"}, "NY:SOXL"],
    }

    assert validate_hello(hello) == [
        {"exchange": "ND", "symbol": "AAPL"},
        {"exchange": "NY", "symbol": "SOXL"},
    ]
    with pytest.raises(KiwoomBridgeError, match="protocol version"):
        validate_hello({**hello, "version": 1})
    with pytest.raises(KiwoomBridgeError, match="non-US"):
        validate_hello({**hello, "market": "KR"})


def test_trade_is_normalized_for_existing_us_tick_pipeline():
    tick = bridge_trade_tick(
        {
            "type": "trade",
            "version": 2,
            "market": "US",
            "exchange": "ND",
            "symbol": "AAPL",
            "storage_symbol": "ND:AAPL",
            "sequence": 42,
            "received_at": "2026-07-20T13:30:01Z",
            "price": "211.25",
            "trade_volume": "7",
            "best_bid": "211.24",
            "best_ask": "211.26",
        }
    )

    assert tick is not None
    assert tick.symbol == "AAPL"
    assert tick.exchange == BRIDGE_EXCHANGE
    assert tick.price == Decimal("211.25")
    assert tick.volume == Decimal("7")
    assert tick.bid == Decimal("211.24")
    assert tick.ask == Decimal("211.26")
    assert tick.raw["provider"] == "Kiwoom US Mock Windows WebSocket"
    assert tick.raw["exchange_code"] == "ND"


def test_receiver_ignores_snapshot_and_batches_trade_messages(tmp_path):
    sink = Sink()
    collector = KiwoomUSWindowsBridgeCollector(
        sink,
        "ws://example",
        "token",
        min_symbols=1,
        status_path=tmp_path / "status.json",
    )
    collector.authenticated = True
    current = datetime.now(timezone.utc).isoformat()
    collector._on_message(None, json.dumps({"type": "snapshot", "symbol": "AAPL", "price": 200}))
    collector._on_message(
        None,
        json.dumps(
            {
                "type": "trade",
                "market": "US",
                "exchange": "ND",
                "symbol": "AAPL",
                "sequence": 1,
                "received_at": current,
                "price": 200,
            }
        ),
    )
    collector._on_message(
        None,
        json.dumps(
            {
                "type": "trade",
                "market": "US",
                "exchange": "ND",
                "symbol": "MSFT",
                "sequence": 3,
                "received_at": current,
                "price": 510,
            }
        ),
    )

    assert sink.rows == []
    assert collector.received_trades == 2
    assert collector.sequence_gaps == 1
    assert collector._flush_pending_once() == 2
    assert len(sink.rows) == 1
    assert sink.rows[0][1] == {"accumulate_bar_volume": True}


def test_replace_symbols_uses_v2_object_payload_and_ack_can_omit_symbols(tmp_path, monkeypatch):
    desired = [
        {"exchange": "ND", "symbol": "AAPL"},
        {"exchange": "NY", "symbol": "SOXL"},
    ]
    monkeypatch.setattr(
        "kis_us_trader.kiwoom_us_bridge_ws.desired_bridge_universe",
        lambda limit: desired,
    )
    collector = KiwoomUSWindowsBridgeCollector(
        Sink(),
        "ws://example",
        "token",
        min_symbols=2,
        status_path=tmp_path / "status.json",
    )
    websocket = WebSocket()

    collector._refresh_universe(websocket, force=True)
    request = websocket.sent[0]
    assert request["type"] == "replace_symbols"
    assert request["market"] == "US"
    assert request["symbols"] == desired

    collector._on_message(
        websocket,
        json.dumps({"type": "subscribed", "request_id": request["request_id"]}),
    )
    assert websocket.closed is False
    assert collector.bridge_symbols == ["ND:AAPL", "NY:SOXL"]
    assert collector.pending_replace_request == ""


def test_desired_universe_keeps_priority_symbols_and_caps_at_200(monkeypatch):
    monkeypatch.setattr(
        "kis_us_trader.kiwoom_us_bridge_ws.fetch_sp500_constituents",
        lambda: [
            {"symbol": f"TEST{index}", "exchange_code": "NY"}
            for index in range(300)
        ],
    )

    universe = desired_bridge_universe(200)

    assert len(universe) == 200
    assert {"exchange": "ND", "symbol": "TQQQ"} in universe
    assert {"exchange": "ND", "symbol": "SNDQ"} in universe
    assert len({row["symbol"] for row in universe}) == 200


def test_heartbeat_disconnect_closes_connection(tmp_path):
    collector = KiwoomUSWindowsBridgeCollector(
        Sink(),
        "ws://example",
        "token",
        min_symbols=1,
        status_path=tmp_path / "status.json",
    )
    collector.authenticated = True
    websocket = WebSocket()

    collector._on_message(
        websocket,
        json.dumps({"type": "heartbeat", "kiwoom_connected": False}),
    )

    assert websocket.closed is True
