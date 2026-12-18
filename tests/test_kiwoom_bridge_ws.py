from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from kis_us_trader.kiwoom_bridge_ws import (
    BRIDGE_EXCHANGE,
    KiwoomBridgeError,
    KiwoomWindowsBridgeCollector,
    auth_message,
    bridge_token,
    bridge_trade_tick,
    desired_bridge_universe,
    validate_hello,
)


def test_bridge_token_reads_standalone_token_from_document(tmp_path, monkeypatch):
    path = tmp_path / "token.txt"
    path.write_text("브리지 인증 토큰\n" + "a" * 64 + "\n\n사용 예시\nexport TOKEN='hidden'\n")
    monkeypatch.delenv("KIWOOM_BRIDGE_TOKEN", raising=False)
    monkeypatch.setenv("KIWOOM_BRIDGE_TOKEN_FILE", str(path))

    assert bridge_token() == "a" * 64


def test_auth_message_uses_bridge_protocol():
    assert json.loads(auth_message("secret")) == {"type": "auth", "token": "secret"}


def test_validate_hello_requires_protocol_and_minimum_universe():
    hello = {"type": "hello", "version": 1, "symbols": ["005930"], "dropped_count": 0}

    assert validate_hello(hello, 1) == ["005930"]
    with pytest.raises(KiwoomBridgeError, match="at least 30"):
        validate_hello(hello, 30)


def test_bridge_trade_is_normalized_to_existing_korean_symbol():
    tick = bridge_trade_tick(
        {
            "type": "trade",
            "symbol": "005930",
            "sequence": 12,
            "received_at": "2026-07-17T00:01:02Z",
            "market_time": "090102",
            "price": "-87000",
            "best_bid": "86900",
            "best_ask": "87000",
            "trade_volume": "-15",
        },
        {"005930": "005930.KS"},
        {"005930": "삼성전자"},
    )

    assert tick is not None
    assert tick.symbol == "005930.KS"
    assert tick.exchange == BRIDGE_EXCHANGE
    assert tick.price == Decimal("87000")
    assert tick.volume == Decimal("15")
    assert tick.bid == Decimal("86900")
    assert tick.raw["stk_nm"] == "삼성전자"


def test_collector_detects_sequence_gap_and_ignores_snapshots():
    class Sink:
        def __init__(self):
            self.rows = []

        def latest_ticks(self, _symbols):
            return [{"symbol": "005930.KS", "name": "삼성전자"}]

        def insert_ticks(self, ticks, **kwargs):
            self.rows.append((ticks, kwargs))

    sink = Sink()
    collector = KiwoomWindowsBridgeCollector(sink, "ws://example", "token", min_symbols=1)
    collector.authenticated = True
    collector._on_message(None, json.dumps({"type": "snapshot", "symbol": "005930", "price": 1}))
    current = datetime.now(timezone.utc).isoformat()
    collector._on_message(
        None,
        json.dumps({"type": "trade", "symbol": "005930", "sequence": 1, "received_at": current, "price": 87000}),
    )
    collector._on_message(
        None,
        json.dumps({"type": "trade", "symbol": "005930", "sequence": 3, "received_at": current, "price": 87100}),
    )

    # The WebSocket callback only enqueues; storage happens on the writer task.
    assert sink.rows == []
    assert collector._flush_pending_once() == 2
    assert len(sink.rows) == 1
    assert len(sink.rows[0][0]) == 2
    assert sink.rows[0][1] == {"accumulate_bar_volume": True}
    assert collector.sequence_gaps == 1
    assert collector.received_trades == 2
    assert collector.persisted_trades == 2


def test_desired_bridge_universe_keeps_symbol_names_and_alphanumeric_codes(monkeypatch):
    monkeypatch.setattr(
        "kis_us_trader.kiwoom_bridge_ws.fetch_korea_top_gainers",
        lambda limit: [
            {"code": "348370", "symbol": "348370.KQ", "name": "엔켐"},
            {"code": "0197X0", "symbol": "0197X0.KS", "name": "인버스 ETF"},
        ],
    )
    codes, symbols, names = desired_bridge_universe(30)
    assert codes[:2] == ["348370", "0197X0"]
    assert symbols["348370"] == "348370.KQ"
    assert names["0197X0"] == "인버스 ETF"


def test_directional_bridge_universe_contains_only_leverage_and_inverse(monkeypatch):
    monkeypatch.setattr(
        "kis_us_trader.kiwoom_bridge_ws.fetch_korea_top_gainers",
        lambda _limit: pytest.fail("directional-only mode must not fetch general-stock gainers"),
    )

    codes, symbols, names = desired_bridge_universe(30, directional_only=True)

    assert codes == ["122630", "114800", "252670", "0193W0", "0193T0", "0193L0", "0197X0"]
    assert set(symbols.values()) == {
        "122630.KS",
        "114800.KS",
        "252670.KS",
        "0193W0.KS",
        "0193T0.KS",
        "0193L0.KS",
        "0197X0.KS",
    }
    assert names["122630"] == "KODEX 레버리지"


def test_collector_closes_connection_when_kiwoom_disconnects():
    class Sink:
        def latest_ticks(self, _symbols):
            return []

    class WebSocket:
        closed = False

        def close(self):
            self.closed = True

    collector = KiwoomWindowsBridgeCollector(Sink(), "ws://example", "token", min_symbols=1)
    collector.authenticated = True
    websocket = WebSocket()
    collector._on_message(
        websocket,
        json.dumps({"type": "heartbeat", "kiwoom_connected": False}),
    )
    assert websocket.closed is True


def test_collector_writes_connected_and_streaming_status(tmp_path):
    class Sink:
        def latest_ticks(self, _symbols):
            return [{"symbol": "005930.KS", "name": "삼성전자"}]

        def insert_ticks(self, _ticks, **_kwargs):
            return None

    class WebSocket:
        closed = False

        def send(self, _message):
            return None

        def close(self):
            self.closed = True

    status_path = tmp_path / "status.json"
    collector = KiwoomWindowsBridgeCollector(
        Sink(),
        "ws://example",
        "token",
        min_symbols=1,
        status_path=status_path,
    )
    websocket = WebSocket()
    collector._on_message(
        websocket,
        json.dumps(
            {
                "type": "hello",
                "version": 1,
                "symbols": ["005930"],
                "dropped_count": 0,
                "kiwoom_connected": True,
            }
        ),
    )
    connected = json.loads(status_path.read_text(encoding="utf-8"))
    assert connected["state"] == "connected"
    assert connected["subscribed_symbols"] == 1

    collector.last_status_write = 0
    collector._on_message(
        websocket,
        json.dumps(
            {
                "type": "trade",
                "symbol": "005930",
                "sequence": 1,
                "received_at": datetime.now(timezone.utc).isoformat(),
                "price": 87000,
            }
        ),
    )
    streaming = json.loads(status_path.read_text(encoding="utf-8"))
    assert streaming["state"] == "streaming"
    assert streaming["received_trades"] == 1
    assert streaming["queue_depth"] == 1
    assert streaming["last_tick_symbol"] == "005930.KS"


def test_collector_batches_many_messages_into_one_database_write():
    class Sink:
        def __init__(self):
            self.rows = []

        def latest_ticks(self, _symbols):
            return [{"symbol": "005930.KS", "name": "삼성전자"}]

        def insert_ticks(self, ticks, **kwargs):
            self.rows.append((list(ticks), kwargs))

    sink = Sink()
    collector = KiwoomWindowsBridgeCollector(
        sink,
        "ws://example",
        "token",
        min_symbols=1,
        batch_size=100,
    )
    collector.authenticated = True
    current = datetime.now(timezone.utc).isoformat()
    for sequence in range(1, 51):
        collector._on_message(
            None,
            json.dumps(
                {
                    "type": "trade",
                    "symbol": "005930",
                    "sequence": sequence,
                    "received_at": current,
                    "price": 87000 + sequence,
                }
            ),
        )

    assert collector.received_trades == 50
    assert sink.rows == []
    assert collector._flush_pending_once() == 50
    assert len(sink.rows) == 1
    assert len(sink.rows[0][0]) == 50
