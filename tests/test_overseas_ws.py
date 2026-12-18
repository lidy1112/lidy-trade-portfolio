from __future__ import annotations

import json
from pathlib import Path

import pytest

from kis_us_trader.config import KISConfig
from kis_us_trader.overseas_ws import (
    OVERSEAS_EXECUTION_FIELDS,
    OverseasSubscription,
    OverseasWebSocketCollector,
    parse_overseas_execution_message,
    select_subscriptions,
    subscription_message,
)


def execution_wire(**changes: str) -> str:
    values = {field: "0" for field in OVERSEAS_EXECUTION_FIELDS}
    values.update(
        {
            "symbol": "AAPL",
            "business_date": "20260723",
            "local_date": "20260723",
            "local_time": "101530",
            "korea_date": "20260723",
            "korea_time": "231530",
            "price": "215.42",
            "bid": "215.41",
            "ask": "215.43",
            "execution_volume": "17",
            "accumulated_volume": "123456",
        }
    )
    values.update(changes)
    return "^".join(values[field] for field in OVERSEAS_EXECUTION_FIELDS)


def test_parses_official_overseas_execution_wire_format() -> None:
    rows = parse_overseas_execution_message(f"0|HDFSCNT0|001|{execution_wire()}")

    assert len(rows) == 1
    assert rows[0].symbol == "AAPL"
    assert str(rows[0].price) == "215.42"
    assert str(rows[0].volume) == "17"
    assert str(rows[0].bid) == "215.41"
    assert rows[0].ts.isoformat() == "2026-07-23T23:15:30+09:00"
    assert rows[0].raw["session"] == "regular"
    assert rows[0].raw["accumulated_volume"] == "123456"


def test_parser_normalizes_class_share_symbol_and_multiple_rows() -> None:
    first = execution_wire(symbol="BRK/B")
    second = execution_wire(symbol="AAPL", price="216.00", korea_time="231531")

    rows = parse_overseas_execution_message(f"0|HDFSCNT0|002|{first}^{second}")

    assert [row.symbol for row in rows] == ["BRK.B", "AAPL"]
    assert [str(row.price) for row in rows] == ["215.42", "216.00"]


def test_subscription_uses_us_market_and_wire_symbol() -> None:
    target = OverseasSubscription("BRK.B", "NYS")
    payload = json.loads(subscription_message("approval", target))

    assert payload["header"]["approval_key"] == "approval"
    assert payload["body"]["input"] == {"tr_id": "HDFSCNT0", "tr_key": "DNYSBRK/B"}


def test_select_subscriptions_prioritizes_and_respects_registration_budget() -> None:
    targets = select_subscriptions(
        ["AAPL:ND", "MSFT:ND", "JPM:NY", "SOXL:NY"],
        ["SOXL:NY", "JPM:NY"],
        max_symbols=3,
    )

    assert [(target.symbol, target.market) for target in targets] == [
        ("SOXL", "NYS"),
        ("JPM", "NYS"),
        ("AAPL", "NAS"),
    ]


def test_priorities_do_not_add_symbols_outside_requested_universe() -> None:
    targets = select_subscriptions(["AAPL:ND"], ["SOXL:NY", "AAPL:ND"], max_symbols=10)

    assert [(target.symbol, target.market) for target in targets] == [("AAPL", "NAS")]


def test_select_subscriptions_rejects_more_than_kis_session_limit() -> None:
    with pytest.raises(ValueError, match="between 1 and 41"):
        select_subscriptions(["AAPL:ND"], max_symbols=42)


class Sink:
    def __init__(self) -> None:
        self.calls: list[tuple[list[object], bool]] = []

    def insert_ticks(self, ticks: list[object], *, accumulate_bar_volume: bool = False) -> None:
        self.calls.append((ticks, accumulate_bar_volume))


class WebSocket:
    def __init__(self) -> None:
        self.sent: list[str] = []

    def send(self, message: str) -> None:
        self.sent.append(message)


def test_collector_stores_execution_volume_as_incremental_bar_volume(tmp_path: Path) -> None:
    sink = Sink()
    collector = OverseasWebSocketCollector(
        KISConfig("app", "secret", "account", env="live"),
        sink,  # type: ignore[arg-type]
        [OverseasSubscription("AAPL", "NAS")],
        status_path=tmp_path / "status.json",
    )

    collector._on_message(WebSocket(), f"0|HDFSCNT0|001|{execution_wire()}")

    assert len(sink.calls) == 1
    ticks, accumulate = sink.calls[0]
    assert accumulate is True
    assert len(ticks) == 1
    assert ticks[0].exchange == "KIS_US"
    assert str(ticks[0].volume) == "17"
    status = json.loads((tmp_path / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "streaming"
    assert status["tick_count"] == 1


def test_collector_rejects_paper_environment_before_network(tmp_path: Path) -> None:
    collector = OverseasWebSocketCollector(
        KISConfig("app", "secret", "account", env="paper"),
        Sink(),  # type: ignore[arg-type]
        [OverseasSubscription("AAPL", "NAS")],
        status_path=tmp_path / "status.json",
    )

    with pytest.raises(ValueError, match="requires KIS_ENV=live"):
        collector.run()
