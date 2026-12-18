import json
from datetime import datetime, timezone

import pytest

from kis_us_trader import server


class FakeCursor:
    def __init__(self, results):
        self.results = list(results)

    def execute(self, _query, _params):
        pass

    def fetchall(self):
        return self.results.pop(0)

    def fetchone(self):
        return self.results.pop(0)

    def close(self):
        pass


class FakeConnection:
    def __init__(self, results):
        self.cursor_value = FakeCursor(results)

    def cursor(self):
        return self.cursor_value


class FakeStore:
    def __init__(self, results):
        self.conn = FakeConnection(results)


def test_stable_broker_trades_keeps_same_day_snapshot_on_empty_response():
    cached = {
        "trades_session_date": "2026-07-22",
        "trades": [{"order_no": "123", "symbol": "005930.KS"}],
    }

    trades, session_date, stale = server.stable_broker_trades(
        [],
        cached,
        "KR",
        reference=datetime(2026, 7, 22, 11, 30, tzinfo=server.KST),
    )

    assert trades == cached["trades"]
    assert session_date == "2026-07-22"
    assert stale is True


def test_stable_broker_trades_clears_snapshot_on_market_date_change():
    cached = {
        "trades_session_date": "2026-07-21",
        "trades": [{"order_no": "123", "symbol": "005930.KS"}],
    }

    trades, session_date, stale = server.stable_broker_trades(
        [],
        cached,
        "KR",
        reference=datetime(2026, 7, 22, 0, 1, tzinfo=server.KST),
    )

    assert trades == []
    assert session_date == "2026-07-22"
    assert stale is False


def test_domestic_execution_cache_is_read_without_broker_query(tmp_path, monkeypatch):
    path = tmp_path / "executions.json"
    now = datetime.now(server.KST)
    path.write_text(
        json.dumps(
            {
                "updated_at": now.isoformat(),
                "session_date": now.date().isoformat(),
                "cntr": [{"ord_no": "123", "cntr_qty": "1"}],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("KIWOOM_MOCK_EXECUTION_CACHE_FILE", str(path))

    payload = server.read_domestic_execution_cache()

    assert payload is not None
    assert payload["cntr"] == [{"ord_no": "123", "cntr_qty": "1"}]


def test_multi_account_returns_skip_partial_account_totals():
    first = datetime(2026, 7, 20, 1, 0, tzinfo=timezone.utc)
    second = datetime(2026, 7, 20, 1, 1, tzinfo=timezone.utc)
    rows = [
        ["a", first, 10_000_000, 10_000_000, 0, 0, 0],
        ["b", second, 10_000_000, 10_000_000, 0, 0, 0],
    ]
    store = FakeStore([[], rows])

    points = server.multi_account_return_points(
        store,
        ["a", "b"],
        20_000_000,
        100,
        cutoff=first,
        market="KR",
    )

    assert len(points) == 1
    assert points[0]["equity"] == 20_000_000
    assert points[0]["return_pct"] == 0


def test_return_graph_has_no_activity_without_trades_or_positions():
    store = FakeStore([[False]])

    assert server.paper_return_activity(store, ["kr-paper-scalp"]) is False


def test_kiwoom_broker_return_chart_ends_at_current_account_equity():
    broker = {
        "starting_equity": 100_000_000,
        "equity": 99_990_000,
        "total_pnl": -10_000,
        "return_pct": -0.01,
        "time": "2026-07-20T13:05:00+09:00",
        "unrealized_pnl": 0,
        "positions": [],
        "trades": [
            {
                "time": "2026-07-20T13:01:00+09:00",
                "order_no": "1",
                "side": "BUY",
                "symbol": "005930.KS",
                "notional": 1_000_000,
                "commission": 3_500,
                "realized_pnl": None,
            },
            {
                "time": "2026-07-20T13:03:00+09:00",
                "order_no": "2",
                "side": "SELL",
                "symbol": "005930.KS",
                "notional": 1_010_000,
                "commission": 3_500,
                "tax": 2_000,
                "entry_commission": 3_500,
                "cost_basis": 1_003_500,
                "realized_pnl": 1_000,
            },
        ],
    }

    points = server.kiwoom_broker_return_points(broker)

    # The final point comes from the current broker balance, so the chart and
    # account summary agree even when unrealized P/L is present.
    assert len(points) == 3
    assert points[0]["pnl"] == -3_500
    assert points[1]["equity"] == 100_001_000
    assert points[-1]["equity"] == 99_990_000
    assert points[-1]["pnl"] == -10_000
    assert points[-1]["return_pct"] == -0.01


def test_broker_return_chart_emits_live_balance_without_fill_events():
    broker = {
        "starting_equity": 100_000,
        "equity": 100_250,
        "cash": 90_000,
        "position_value": 10_250,
        "unrealized_pnl": 250,
        "positions": [{"symbol": "AAPL"}],
        "time": "2026-07-21T12:00:00-04:00",
        "trades": [],
    }

    points = server.kiwoom_broker_return_points(broker)

    assert len(points) == 1
    assert points[0]["equity"] == 100_250
    assert points[0]["return_pct"] == 0.25


def test_human_readable_kst_broker_timestamp_is_parseable():
    parsed = server.parse_broker_timestamp("2026-07-22 01:21:45 KST")

    assert parsed == datetime(2026, 7, 22, 1, 21, 45, tzinfo=server.KST)


def test_us_minute_cutoff_uses_current_et_market_day_during_session():
    reference = datetime(2026, 7, 21, 12, 0, tzinfo=server.ET)

    cutoff = server.returns_minute_cutoff(reference, "US")

    assert cutoff == datetime(2026, 7, 21, 4, 0, tzinfo=server.ET).astimezone(server.KST)


def test_us_minute_cutoff_uses_prior_market_day_before_premarket():
    reference = datetime(2026, 7, 21, 3, 0, tzinfo=server.ET)

    cutoff = server.returns_minute_cutoff(reference, "US")

    assert cutoff == datetime(2026, 7, 20, 4, 0, tzinfo=server.ET).astimezone(server.KST)


def test_broker_return_points_exclude_prior_market_day_events():
    broker = {
        "starting_equity": 100_000,
        "trades": [
            {"time": "2026-07-20T12:00:00-04:00", "side": "BUY", "notional": 100, "commission": 1},
            {"time": "2026-07-21T12:00:00-04:00", "side": "BUY", "notional": 100, "commission": 2},
        ],
    }

    points = server.kiwoom_broker_return_points(
        broker,
        cutoff=datetime(2026, 7, 21, 4, 0, tzinfo=server.ET),
        include_live=False,
    )

    assert len(points) == 1
    assert points[0]["pnl"] == -2


def test_broker_return_tickers_only_include_current_market_day_trades():
    broker = {
        "trades": [
            {
                "symbol": "OLD",
                "time": "2026-07-20T12:00:00-04:00",
                "side": "BUY",
                "notional": 100,
            },
            {
                "symbol": "TODAY",
                "time": "2026-07-21T10:00:00-04:00",
                "side": "BUY",
                "notional": 200,
            },
        ],
        "positions": [
            {"symbol": "OLD", "quantity": 1, "avg_price": 100, "current_price": 101},
            {"symbol": "TODAY", "quantity": 2, "avg_price": 100, "current_price": 102},
            {"symbol": "CARRY", "quantity": 3, "avg_price": 100, "current_price": 103},
        ],
    }

    symbols = server.kiwoom_broker_return_symbols(
        broker,
        cutoff=datetime(2026, 7, 21, 4, 0, tzinfo=server.ET),
    )

    assert [row["symbol"] for row in symbols] == ["TODAY"]
    assert symbols[0]["open"] is True


def test_broker_history_is_anchored_without_a_discontinuous_last_jump():
    events = [
        {"time": "2026-07-21T10:00:00-04:00", "pnl": -20, "equity": 99_980, "return_pct": -0.02},
        {"time": "2026-07-21T11:00:00-04:00", "pnl": -100, "equity": 99_900, "return_pct": -0.1},
    ]
    history = [
        {"time": "2026-07-21T12:00:00-04:00", "pnl": 50, "equity": 100_050, "return_pct": 0.05},
    ]

    points = server.merge_broker_return_history(events, history, 100_000)

    assert [point["pnl"] for point in points] == [130, 50, 50]
    assert points[-1]["equity"] == 100_050


def test_broker_history_rebuilds_old_snapshot_pnl_from_canonical_basis(monkeypatch):
    class Cursor:
        def execute(self, *_args):
            pass

        def fetchall(self):
            return [
                (
                    datetime(2026, 7, 22, 15, 29, tzinfo=server.KST),
                    74_606_962,
                    89_217_146,
                    89_217_146,
                    0,
                    0,
                    14_610_184,
                    0,
                )
            ]

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setattr(server.pg8000.dbapi, "connect", lambda **_kwargs: Connection())

    points = server.kiwoom_broker_equity_history(
        "postgresql://user:pass@localhost/db",
        "KR",
        starting_equity=100_000_000,
    )

    assert points[-1]["equity"] == 89_217_146
    assert points[-1]["pnl"] == -10_782_854
    assert points[-1]["return_pct"] == -10.782854


def test_kiwoom_broker_symbol_chart_uses_net_realized_pnl():
    broker = {
        "starting_equity": 100_000_000,
        "positions": [],
        "trades": [
            {
                "time": "2026-07-20T13:01:00+09:00",
                "order_no": "1",
                "side": "BUY",
                "symbol": "005930.KS",
                "notional": 1_000_000,
                "commission": 3_500,
            },
            {
                "time": "2026-07-20T13:03:00+09:00",
                "order_no": "2",
                "side": "SELL",
                "symbol": "005930.KS",
                "commission": 3_500,
                "tax": 2_000,
                "entry_commission": 3_500,
                "cost_basis": 1_003_500,
                "realized_pnl": 1_000,
            },
        ],
    }

    points = server.kiwoom_broker_return_points(broker, symbol="005930.KS")

    assert points[-1]["pnl"] == 1_000
    assert points[-1]["return_pct"] == 1_000 / 1_003_500 * 100


def test_kiwoom_broker_strategy_view_uses_only_filled_orders():
    broker = {
        "starting_equity": 100_000,
        "cash": 90_000,
        "equity": 99_000,
        "positions": [
            {
                "symbol": "AAPL",
                "quantity": 10,
                "avg_price": 100,
                "market_value": 1_010,
                "unrealized_pnl": 10,
            }
        ],
        "trades": [
            {
                "order_no": "0001",
                "side": "BUY",
                "symbol": "AAPL",
                "qty": 10,
                "notional": 1_000,
                "time": "2026-07-20T13:00:00+09:00",
            },
            {
                "order_no": "0002",
                "side": "BUY",
                "symbol": "MSFT",
                "qty": 10,
                "notional": 2_000,
                "time": "2026-07-20T13:01:00+09:00",
            },
        ],
    }
    view = server.kiwoom_broker_strategy_view(
        broker,
        [
            {"account_id": "paper-scalp", "order_no": "0001", "status": "FILLED"},
            {"account_id": "paper-trend", "order_no": "0002", "status": "REJECTED"},
        ],
        "paper-scalp",
        25_000,
    )
    assert [row["symbol"] for row in view["positions"]] == ["AAPL"]
    assert [row["order_no"] for row in view["trades"]] == ["0001"]
    assert view["cash"] == 24_000
    assert view["equity"] == 25_010


def test_kiwoom_broker_strategy_allocations_reconcile_to_broker_equity():
    broker = {
        "equity": 49_900,
        "positions": [
            {"symbol": "AAPL", "quantity": 10, "avg_price": 100, "market_value": 1_010, "unrealized_pnl": 10}
        ],
        "trades": [
            {"order_no": "1", "side": "BUY", "symbol": "AAPL", "qty": 10, "notional": 1_000, "time": "2026-07-20T13:00:00+09:00"},
            {"order_no": "2", "side": "BUY", "symbol": "AAPL", "qty": 10, "notional": 1_000, "time": "2026-07-20T13:01:00+09:00"},
        ],
    }
    allocations = server.kiwoom_broker_strategy_allocations(
        broker,
        [
            {"account_id": "paper-scalp", "order_no": "1", "status": "FILLED"},
            {"account_id": "paper-trend", "order_no": "2", "status": "FILLED"},
        ],
        {"paper-scalp": 25_000, "paper-trend": 25_000},
    )
    assert sum(float(row["equity"]) for row in allocations.values()) == 49_900
    assert sum(float(row["position_value"]) for row in allocations.values()) == 1_010
    assert sum(float(position["quantity"]) for row in allocations.values() for position in row["positions"]) == 10


def test_attach_broker_strategy_allocations_exposes_ui_position_shape():
    payload = {
        "broker_account": {
            "connected": True,
            "equity": 25_100,
            "positions": [
                {
                    "symbol": "AAPL",
                    "name": "Apple",
                    "quantity": 10,
                    "avg_price": 100,
                    "current_price": 101,
                    "market_value": 1_010,
                    "unrealized_pnl": 10,
                    "return_pct": 1,
                }
            ],
            "trades": [
                {"order_no": "1", "side": "BUY", "symbol": "AAPL", "qty": 10, "notional": 1_000}
            ],
        },
        "accounts": [{"account_id": "paper-scalp", "starting_cash": 25_000}],
        "broker_orders": [{"account_id": "paper-scalp", "order_no": "1", "status": "FILLED"}],
    }
    result = server.attach_broker_strategy_allocations(payload)
    position = result["broker_strategy_positions"]["paper-scalp"][0]
    assert position["symbol"] == "AAPL"
    assert position["name"] == "Apple"
    assert position["qty"] == 10
    assert result["broker_strategy_metrics"]["paper-scalp"]["equity"] == 25_100


def test_domestic_trade_history_does_not_append_internal_ledger_rows():
    payload = {
        "account": {"market": "KR"},
        "broker_account": {
            "connected": True,
            "equity": 100_000,
            "positions": [],
            "trades": [
                {
                    "order_no": "100",
                    "side": "SELL",
                    "symbol": "005930.KS",
                    "qty": 1,
                    "price": 80_000,
                    "entry_price": 79_000,
                    "notional": 80_000,
                }
            ],
        },
        "accounts": [{"account_id": "kr-paper-scalp", "starting_cash": 100_000}],
        "broker_orders": [
            {
                "account_id": "kr-paper-scalp",
                "order_no": "100",
                "status": "FILLED",
                "side": "SELL",
                "symbol": "005930.KS",
                "quantity": 1,
                "reference_price": 79_900,
            },
            {
                "account_id": "kr-paper-scalp",
                "order_no": "99",
                "status": "FILLED",
                "side": "BUY",
                "symbol": "005930.KS",
                "quantity": 1,
                "reference_price": 79_000,
            },
        ],
    }

    result = server.attach_broker_strategy_allocations(payload)

    assert [trade["order_no"] for trade in result["broker_account"]["trades"]] == ["100"]


def test_enrich_kiwoom_broker_trade_basis_uses_remaining_position_average():
    broker = {
        "positions": [{"symbol": "INTC", "quantity": 33, "avg_price": 99.22}],
        "trades": [{
            "order_no": "000001053",
            "side": "SELL",
            "symbol": "INTC",
            "qty": 34,
            "price": 99.11,
            "commission": 0,
            "tax": 0,
            "entry_price": None,
            "realized_pnl": None,
        }],
    }
    server.enrich_kiwoom_broker_trade_basis(broker, [])
    trade = broker["trades"][0]
    assert trade["entry_price"] == 99.22
    assert trade["realized_pnl"] == pytest.approx(-3.74)


def test_enrich_kiwoom_broker_trade_basis_uses_linked_paper_trade_entry():
    broker = {
        "positions": [],
        "trades": [{
            "order_no": "000006892",
            "side": "SELL",
            "symbol": "PALD",
            "qty": 35,
            "price": 11.189402,
            "commission": 0,
            "tax": 0,
            "entry_price": None,
            "realized_pnl": None,
        }],
    }
    orders = [{
        "order_no": "000006892",
        "side": "SELL",
        "symbol": "PALD",
        "status": "FILLED",
        "entry_price": 11.19,
        "exit_price": 11.189402,
        "realized_pnl": -0.29507,
    }]

    server.enrich_kiwoom_broker_trade_basis(broker, orders)

    trade = broker["trades"][0]
    assert trade["entry_price"] == 11.19
    assert trade["exit_price"] == 11.189402
    assert trade["realized_pnl"] == pytest.approx(-0.29507)
    assert trade["return_pct"] == pytest.approx(-0.29507 / (11.19 * 35) * 100)


def test_enrich_kiwoom_broker_trade_basis_reconstructs_prior_day_korean_basis():
    broker = {
        "positions": [],
        "trades": [
            {
                "order_no": "0092620",
                "side": "SELL",
                "symbol": "0194N0.KS",
                "time": "2026-07-22T11:37:07+09:00",
                "qty": 437,
                "price": 13_526,
                "commission": 0,
                "tax": 0,
                "entry_price": None,
                "realized_pnl": None,
            },
            {
                "order_no": "0087768",
                "side": "SELL",
                "symbol": "0194N0.KS",
                "time": "2026-07-22T11:20:46+09:00",
                "qty": 1_020,
                "price": 13_635,
                "commission": 0,
                "tax": 0,
                "entry_price": None,
                "realized_pnl": None,
            },
        ],
    }
    orders = [
        {
            "order_no": "0112257",
            "side": "BUY",
            "symbol": "0194N0",
            "status": "FILLED",
            "quantity": 1_601,
            "filled_quantity": 1_601,
            "fill_price": 12_470,
            "reference_price": 12_486.24,
            "created_at": "2026-07-21T12:43:03+09:00",
        },
        {
            "order_no": "0112797",
            "side": "SELL",
            "symbol": "0194N0",
            "status": "FILLED",
            "quantity": 1_601,
            "filled_quantity": 1_601,
            "fill_price": 12_499,
            "reference_price": 12_413.79,
            "created_at": "2026-07-21T12:44:59+09:00",
        },
        {
            "order_no": "0148942",
            "side": "BUY",
            "symbol": "0194N0",
            "status": "FILLED",
            "quantity": 1_627,
            "filled_quantity": 1_627,
            "fill_price": 12_323,
            "reference_price": 12_286.14,
            "created_at": "2026-07-21T14:41:46+09:00",
        },
        {
            "order_no": "0160371",
            "side": "SELL",
            "symbol": "0194N0",
            "status": "PARTIAL",
            "quantity": 1_627,
            "filled_quantity": 170,
            "fill_price": 12_300,
            "reference_price": 12_298.85,
            "created_at": "2026-07-21T15:20:05+09:00",
        },
    ]

    server.enrich_kiwoom_broker_trade_basis(broker, orders)

    assert broker["trades"][0]["entry_price"] == pytest.approx(12_323)
    assert broker["trades"][1]["entry_price"] == pytest.approx(12_323)
