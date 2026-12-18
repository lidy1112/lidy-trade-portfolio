from datetime import datetime, timezone
from decimal import Decimal

import pytest

from kiwoom_trader.kr_live_executor import (
    KRLiveSettings,
    KiwoomKRLiveGateway,
    _orderable_cash,
    manual_exit_reason,
    _quantity_for_trade,
    domestic_liquidation_window,
    domestic_session_closed,
)
from kis_us_trader.kiwoom_bridge_ws import KiwoomBridgeError, validate_hello


def test_settings_match_requested_krw_caps(tmp_path):
    path = tmp_path / "live.env"
    path.write_text(
        "\n".join(
            [
                "KIWOOM_KR_LIVE_START_AT=2026-07-24T07:00:00+09:00",
                "KIWOOM_KR_LIVE_MAX_ORDER_NOTIONAL_KRW=20000000",
                "KIWOOM_KR_LIVE_MAX_DAILY_BUY_NOTIONAL_KRW=20000000",
                "KIWOOM_KR_LIVE_MAX_SYMBOL_NOTIONAL_KRW=10000000",
                "KIWOOM_KR_LIVE_MAX_ORDER_QUANTITY=0",
            ]
        ),
        encoding="utf-8",
    )
    settings = KRLiveSettings.from_env(path)
    assert settings.max_order_notional_krw == Decimal("20000000")
    assert settings.max_daily_buy_notional_krw == Decimal("20000000")
    assert settings.max_symbol_notional_krw == Decimal("10000000")
    assert settings.max_order_quantity == 0


def test_orderable_cash_prefers_100_percent_cash_field():
    assert _orderable_cash({"ord_alow_amt": "0", "100stk_ord_alow_amt": "520947"}) == Decimal("520947")
    assert _orderable_cash({"pymn_alow_amt": "125000"}) == Decimal("125000")


def test_bridge_accepts_small_initial_universe_when_replace_supported():
    hello = {
        "type": "hello",
        "version": 1,
        "kiwoom_connected": True,
        "symbols": ["122630", "114800"],
        "capabilities": ["replace_symbols"],
    }
    assert validate_hello(hello, 30, allow_symbol_replacement=True) == ["122630", "114800"]


def test_bridge_rejects_small_universe_without_replacement():
    hello = {"type": "hello", "version": 1, "kiwoom_connected": True, "symbols": ["122630"]}
    with pytest.raises(KiwoomBridgeError):
        validate_hello(hello, 30)


def test_sell_quantity_is_limited_to_broker_holding(monkeypatch):
    settings = KRLiveSettings(start_at=datetime.now(timezone.utc))
    trade = {"side": "SELL", "quantity": Decimal("100"), "price": Decimal("25000"), "symbol": "005930"}
    account = {"positions": {"005930": 7}, "orderable_cash": Decimal("0")}
    gateway = object.__new__(KiwoomKRLiveGateway)
    quantity, notional, reason = _quantity_for_trade("postgres://unused", trade, account, settings, gateway)
    assert quantity == 7
    assert notional == Decimal("175000")
    assert reason == ""


def test_validation_submit_never_calls_broker_order():
    class Client:
        def domestic_order(self, *args, **kwargs):
            raise AssertionError("validation mode must not send domestic_order")

    settings = KRLiveSettings(start_at=datetime.now(timezone.utc))
    gateway = KiwoomKRLiveGateway(Client(), settings)
    trade = {"side": "BUY", "symbol": "005930", "price": Decimal("70000")}
    result = gateway.submit(trade, 1, execute=False)
    assert result == {"status": "VALIDATED", "quantity": 1}


def test_manual_position_exit_uses_existing_thresholds():
    assert manual_exit_reason(
        avg_price=Decimal("100"),
        current_price=Decimal("101.2"),
        take_profit_pct=Decimal("0.012"),
        stop_loss_pct=Decimal("0.01"),
    ).startswith("manual-close take-profit")
    assert manual_exit_reason(
        avg_price=Decimal("100"),
        current_price=Decimal("99"),
        take_profit_pct=Decimal("0.012"),
        stop_loss_pct=Decimal("0.01"),
    ).startswith("manual-close stop-loss")
    assert manual_exit_reason(
        avg_price=Decimal("100"),
        current_price=Decimal("100.4"),
        take_profit_pct=Decimal("0.012"),
        stop_loss_pct=Decimal("0.01"),
    ) == ""


def test_domestic_close_window_is_ten_minutes_before_1530():
    # Explicit KST offsets avoid depending on the host timezone in tests.
    from datetime import timedelta
    kst = timezone(timedelta(hours=9))
    assert domestic_liquidation_window(datetime(2026, 7, 24, 15, 20, tzinfo=kst))
    assert domestic_liquidation_window(datetime(2026, 7, 24, 15, 29, tzinfo=kst))
    assert not domestic_liquidation_window(datetime(2026, 7, 24, 15, 30, tzinfo=kst))
    assert domestic_session_closed(datetime(2026, 7, 24, 15, 30, tzinfo=kst))
