from decimal import Decimal

import pytest

from kiwoom_trader.client import KiwoomError
from kiwoom_trader.live_us import (
    _us_open_orders,
    _us_orderable_quantity,
    normalize_us_order_price,
    us_asset_display_totals,
)
from kiwoom_trader.us_mock_executor import us_cash_balances


class EmptyOrdersClient:
    def us_open_orders(self):
        raise KiwoomError("[2000](571758:해당 계좌의미체결내역이 없습니다.)")


class OrdersClient:
    def us_open_orders(self):
        return {"result_list": [{"ord_no": "123", "stk_cd": "AAPL"}]}


class BrokenOrdersClient:
    def us_open_orders(self):
        raise KiwoomError("[1700] rate limit")


def test_empty_open_orders_is_a_normal_account_state():
    assert _us_open_orders(EmptyOrdersClient()) == []


def test_open_orders_are_normalized_from_broker_rows():
    assert _us_open_orders(OrdersClient()) == [{"ord_no": "123", "stk_cd": "AAPL"}]


def test_unexpected_open_order_error_is_not_hidden():
    with pytest.raises(KiwoomError, match="rate limit"):
        _us_open_orders(BrokenOrdersClient())


def test_krw_order_service_quantity_uses_krw_and_usd_sides():
    assert _us_orderable_quantity(
        {"krw_ord_alowq_100": "000000000001", "ord_alowq_100": "000000000002"}
    ) == 3


def test_krw_cash_is_kept_separate_from_usd_cash():
    balances = us_cash_balances(
        {
            "krw_entra": "000000123182",
            "result_list": [{"crnc_code": "USD", "fc_entra": "0.00"}],
        }
    )
    assert balances["krw_cash"] == 123182
    assert balances["orderable_cash"] == 0


def test_live_asset_display_separates_usd_equity_and_krw_conversion():
    totals = us_asset_display_totals(
        {"equity": "8.61", "krw_cash": "519424"},
        krw_per_usd=2000,
    )
    assert totals["usd_equity"] == Decimal("8.61")
    assert totals["krw_cash_usd_estimate"] == Decimal("259.71")
    assert totals["total_assets_usd_estimate"] == Decimal("268.32")


def test_us_order_price_uses_kiwoom_tick_precision():
    assert normalize_us_order_price("8.405695") == Decimal("8.40")
    assert normalize_us_order_price("15.3286") == Decimal("15.32")
    assert normalize_us_order_price("0.123456") == Decimal("0.1234")
