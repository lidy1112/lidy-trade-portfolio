from datetime import datetime, timezone
from decimal import Decimal

from kis_us_trader.paper import trade_row


def trade(*, side="SELL", price=Decimal("23750"), qty=Decimal("10"), pnl=Decimal("12500"), snapshot=None):
    return [
        datetime(2026, 7, 16, 0, 30, tzinfo=timezone.utc),
        side,
        "348370.KQ",
        "KOSDAQ",
        qty,
        price,
        price * qty,
        Decimal("1000000"),
        pnl,
        "take-profit",
        False,
        snapshot or {},
    ]


def test_sell_trade_exposes_recorded_entry_and_exit_prices():
    row = trade(snapshot={"entry_price": "22500", "exit_price": "23750"})

    result = trade_row(row)

    assert result["entry_price"] == 22500.0
    assert result["exit_price"] == 23750.0


def test_sell_trade_derives_entry_price_for_historical_rows():
    result = trade_row(trade(snapshot={}))

    assert result["entry_price"] == 22500.0
    assert result["exit_price"] == 23750.0


def test_buy_trade_does_not_report_exit_prices():
    result = trade_row(trade(side="BUY", pnl=None, snapshot={}))

    assert result["entry_price"] is None
    assert result["exit_price"] is None
