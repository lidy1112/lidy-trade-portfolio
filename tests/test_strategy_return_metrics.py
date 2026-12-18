from kis_us_trader import server


def test_strategy_return_uses_pnl_not_order_turnover():
    broker = {
        "positions": [
            {
                "symbol": "AAPL",
                "quantity": 10,
                "avg_price": 100,
                "current_price": 101,
                "market_value": 1010,
                "unrealized_pnl": 10,
            }
        ],
        "trades": [
            {
                "order_no": "000001",
                "side": "BUY",
                "symbol": "AAPL",
                "qty": 10,
                "price": 100,
                "notional": 1000,
                "realized_pnl": None,
            }
        ],
    }
    orders = [
        {
            "order_no": "000001",
            "account_id": "paper-scalp",
            "status": "FILLED",
        }
    ]

    view = server.kiwoom_broker_strategy_view(broker, orders, "paper-scalp", 25_000)

    # The $1,000 BUY is invested capital, not a $1,000 loss.  Only the
    # $10 unrealized gain should affect this strategy's return.
    assert view["cash"] == 24_000
    assert view["equity"] == 25_010
    assert view["total_pnl"] == 10
    assert view["return_pct"] == 0.04


def test_basis_enrichment_does_not_turn_buy_into_realized_pnl():
    broker = {
        "positions": [{"symbol": "AAPL", "quantity": 10, "avg_price": 100}],
        "trades": [{
            "order_no": "1",
            "side": "BUY",
            "symbol": "AAPL",
            "qty": 10,
            "price": 101,
            "entry_price": None,
            "realized_pnl": None,
        }],
    }

    server.enrich_kiwoom_broker_trade_basis(broker, [])

    assert broker["trades"][0]["entry_price"] is None
    assert broker["trades"][0]["realized_pnl"] is None
