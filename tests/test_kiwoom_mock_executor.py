import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from kiwoom_trader.mock_executor import (
    ExecutorSettings,
    KiwoomMockExecutor,
    PaperTrade,
    account_numbers_match,
    domestic_code,
    extract_order_no,
    integer_quantity,
    is_transient_preflight_error,
    linked_account_number,
    margin_limits,
    masked_account_number,
    normalize_account_number,
    position_guard_trigger_reason,
    verify_expected_account,
    write_execution_cache,
)


def test_domestic_code_accepts_database_suffixes_and_alphanumeric_codes():
    assert domestic_code("005930.KS") == "005930"
    assert domestic_code("348370.KQ") == "348370"
    assert domestic_code("0193W0.KS") == "0193W0"


def test_domestic_code_rejects_us_symbol():
    with pytest.raises(ValueError, match="unsupported"):
        domestic_code("AAPL")


def test_integer_quantity_refuses_fractional_korean_shares():
    assert integer_quantity(Decimal("3")) == 3
    with pytest.raises(ValueError, match="positive integer"):
        integer_quantity(Decimal("1.5"))


def test_extract_order_no_supports_kiwoom_and_legacy_shapes():
    assert extract_order_no({"ord_no": "1234567"}) == "1234567"
    assert extract_order_no({"output": {"ODNO": "7654321"}}) == "7654321"
    assert extract_order_no({}) == ""


def test_expected_account_check_blocks_a_different_linked_account(tmp_path):
    class Client:
        config = type("Config", (), {"expected_account": "0000-0000"})()

        def domestic_accounts(self):
            return {"acctNo": "1234560111"}

    result = verify_expected_account(Client())

    assert normalize_account_number("0000-0000") == "81308402"
    assert linked_account_number({"acctNo": "1234560111"}) == "1234560111"
    assert masked_account_number("0000-0000") == "****-8402"
    assert result["matches"] is False
    assert result["expected_masked"] == "****-8402"
    assert result["actual_masked"] == "****-5601"


def test_expected_account_check_accepts_kiwoom_product_suffix():
    class Client:
        config = type("Config", (), {"expected_account": "0000-0000"})()

        def domestic_accounts(self):
            return {"acctNo": "8130840211"}

    result = verify_expected_account(Client())

    assert account_numbers_match("0000-0000", "8130840211") is True
    assert result["matches"] is True
    assert result["expected_masked"] == "****-8402"
    assert result["actual_masked"] == "****-8402"


def test_margin_limits_use_applied_broker_rate():
    cash, margin, rate = margin_limits(
        {
            "aplc_rt": "30%",
            "min_ord_alow_amt": "000009965000",
            "profa_30ord_alow_amt": "000033333333",
            "profa_40ord_alow_amt": "000025000000",
        }
    )
    assert cash == Decimal("9965000")
    assert margin == Decimal("33333333")
    assert rate == "30"


def test_kiwoom_rate_limit_is_a_retryable_preflight_error():
    assert is_transient_preflight_error(
        RuntimeError("허용된 요청 개수를 초과하였습니다[1700:유량=1, API ID=kt00011]")
    )
    assert not is_transient_preflight_error(RuntimeError("invalid account"))


def test_position_guard_triggers_on_etf_or_underlying_stop():
    assert "residual stop" in position_guard_trigger_reason(
        price=Decimal("13450"),
        stop_price=Decimal("13450"),
        underlying_price=Decimal("274500"),
        underlying_stop_price=Decimal("272000"),
    )
    assert "underlying stop" in position_guard_trigger_reason(
        price=Decimal("13650"),
        stop_price=Decimal("13450"),
        underlying_price=Decimal("271500"),
        underlying_stop_price=Decimal("272000"),
    )
    assert position_guard_trigger_reason(
        price=Decimal("13650"),
        stop_price=Decimal("13450"),
        underlying_price=Decimal("274500"),
        underlying_stop_price=Decimal("272000"),
    ) == ""


def test_execution_cache_keeps_same_day_fills_on_transient_empty_response(tmp_path):
    path = tmp_path / "executions.json"
    write_execution_cache(path, {"cntr": [{"ord_no": "123", "cntr_qty": "1"}]})
    write_execution_cache(path, {"cntr": []})

    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["cntr"] == [{"ord_no": "123", "cntr_qty": "1"}]


def test_closing_sell_bypasses_new_exposure_notional_limit():
    class Cursor:
        def execute(self, _query, _params):
            pass

        def fetchone(self):
            return (Decimal("10"),)

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

    executor = object.__new__(KiwoomMockExecutor)
    executor.conn = Connection()
    executor.settings = type("Settings", (), {"max_order_notional": Decimal("1")})()
    trade = PaperTrade(
        paper_trade_id=1,
        account_id="kr-paper-test",
        timestamp=datetime.now(timezone.utc),
        side="SELL",
        symbol="005930.KS",
        quantity=Decimal("10"),
        reference_price=Decimal("100000"),
        reason="test exit",
        strategy_snapshot={},
    )

    assert executor._blocked_reason(trade, "005930", 10, Decimal("1000000")) == ""


def test_daily_buy_limit_includes_filled_orders():
    class Cursor:
        query = ""
        params = ()

        def execute(self, query, params):
            self.query = " ".join(query.split())
            self.params = params

        def fetchone(self):
            return (4, Decimal("110000000"))

        def close(self):
            pass

    cursor = Cursor()

    class Connection:
        def cursor(self):
            return cursor

    executor = object.__new__(KiwoomMockExecutor)
    executor.conn = Connection()
    executor.settings = type(
        "Settings",
        (),
        {
            "max_order_notional": Decimal("20200000"),
            "max_daily_notional": Decimal("120000000"),
            "max_orders_per_day": 0,
        },
    )()
    trade = PaperTrade(
        paper_trade_id=9,
        account_id="kr-paper-test",
        timestamp=datetime.now(timezone.utc),
        side="BUY",
        symbol="005930.KS",
        quantity=Decimal("200"),
        reference_price=Decimal("100000"),
        reason="automatic entry",
        strategy_snapshot={},
    )

    assert executor._blocked_reason(trade, "005930", 200, Decimal("20000000")) == (
        "daily order notional limit reached"
    )
    assert "LOWER(l.side)='buy'" in cursor.query
    assert "FILLED" in cursor.params[1]


def test_manual_buy_bypasses_automatic_daily_limit():
    class Connection:
        def cursor(self):
            pytest.fail("manual request must bypass the automatic daily-limit query")

    executor = object.__new__(KiwoomMockExecutor)
    executor.conn = Connection()
    executor.settings = type(
        "Settings",
        (),
        {
            "max_order_notional": Decimal("20200000"),
            "max_daily_notional": Decimal("1"),
            "max_orders_per_day": 1,
        },
    )()
    trade = PaperTrade(
        paper_trade_id=10,
        account_id="kr-paper-test",
        timestamp=datetime.now(timezone.utc),
        side="BUY",
        symbol="005930.KS",
        quantity=Decimal("1"),
        reference_price=Decimal("100000"),
        reason="manual-full-buy",
        strategy_snapshot={"manual": True},
    )

    assert executor._blocked_reason(trade, "005930", 1, Decimal("100000")) == ""


def test_directional_account_blocks_general_stock_buys_before_broker_submission():
    class Connection:
        def cursor(self):
            pytest.fail("directional universe rejection must precede daily-limit queries")

    executor = object.__new__(KiwoomMockExecutor)
    executor.conn = Connection()
    executor.settings = type(
        "Settings",
        (),
        {
            "max_order_notional": Decimal("100000000"),
            "max_daily_notional": Decimal("0"),
            "max_orders_per_day": 0,
        },
    )()
    trade = PaperTrade(
        paper_trade_id=11,
        account_id="kr-paper-directional",
        timestamp=datetime.now(timezone.utc),
        side="BUY",
        symbol="005930.KS",
        quantity=Decimal("1"),
        reference_price=Decimal("100000"),
        reason="automatic entry",
        strategy_snapshot={},
    )

    assert executor._blocked_reason(trade, "005930", 1, Decimal("100000")) == (
        "directional strategy permits only Korean leverage/inverse instruments"
    )


def test_directional_account_accepts_plain_inverse_buy():
    class Cursor:
        def execute(self, _query, _params):
            pass

        def fetchone(self):
            return (0, Decimal("0"))

        def close(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

    executor = object.__new__(KiwoomMockExecutor)
    executor.conn = Connection()
    executor.settings = type(
        "Settings",
        (),
        {
            "max_order_notional": Decimal("100000000"),
            "max_daily_notional": Decimal("0"),
            "max_orders_per_day": 0,
        },
    )()
    trade = PaperTrade(
        paper_trade_id=12,
        account_id="kr-paper-directional",
        timestamp=datetime.now(timezone.utc),
        side="BUY",
        symbol="114800.KS",
        quantity=Decimal("1"),
        reference_price=Decimal("5000"),
        reason="automatic entry",
        strategy_snapshot={},
    )

    assert executor._blocked_reason(trade, "114800", 1, Decimal("5000")) == ""


def test_order_rate_limit_releases_reservation_for_retry():
    class Client:
        config = type("Config", (), {})()

        def domestic_order(self, *_args, **_kwargs):
            raise RuntimeError("허용된 요청 개수를 초과하였습니다[1700:API ID=kt10001]")

    executor = object.__new__(KiwoomMockExecutor)
    executor.client = Client()
    executor._financing_plan = lambda *_args: ("cash", {"source": "strategy"}, "")
    executor._reserve = lambda *_args: True
    executor._blocked_reason = lambda *_args: ""
    released = []
    executor._release_pending = released.append
    executor._update = lambda *_args, **_kwargs: pytest.fail("rate limit must not be persisted as rejected")
    trade = PaperTrade(
        paper_trade_id=7,
        account_id="kr-paper-test",
        timestamp=datetime.now(timezone.utc),
        side="SELL",
        symbol="005930.KS",
        quantity=Decimal("1"),
        reference_price=Decimal("100000"),
        reason="test exit",
        strategy_snapshot={},
    )

    assert executor.submit(trade) == "DEFERRED"
    assert released == [7]


def test_reconcile_execution_updates_only_latest_reused_order_number():
    class Cursor:
        def __init__(self):
            self.executions = []
            self._result = None

        def execute(self, query, params=()):
            self.executions.append((" ".join(query.split()), params))
            if query.lstrip().startswith("SELECT id,quantity"):
                self._result = (753, Decimal("12"))

        def fetchone(self):
            return self._result

        def close(self):
            pass

    class Connection:
        def __init__(self):
            self.cursor_instance = Cursor()
            self.committed = False

        def cursor(self):
            return self.cursor_instance

        def commit(self):
            self.committed = True

        def rollback(self):
            raise AssertionError("reconciliation should not roll back")

    class Client:
        def domestic_executions(self):
            return {
                "cntr": [
                    {
                        "ord_no": "0037863",
                        "stk_cd": "000150",
                        "cntr_qty": "12",
                        "cntr_pric": "1277830",
                    }
                ]
            }

    executor = object.__new__(KiwoomMockExecutor)
    executor.conn = Connection()
    executor.client = Client()

    executor.reconcile_executions()

    queries = executor.conn.cursor_instance.executions
    update_query, update_params = queries[-1]
    assert "WHERE id=%s" in update_query
    assert "WHERE order_no=%s" not in update_query
    assert update_params[2] == 753
    assert update_params[3] == "FILLED"
    assert executor.conn.committed is True


def test_settings_require_explicit_activation_time(monkeypatch):
    monkeypatch.delenv("KIWOOM_MOCK_START_AT", raising=False)
    with pytest.raises(ValueError, match="START_AT"):
        ExecutorSettings.from_env()


def test_settings_normalize_naive_activation_to_kst(monkeypatch, tmp_path):
    monkeypatch.setenv("KIWOOM_MOCK_START_AT", "2026-07-20T08:50:00")
    monkeypatch.setenv("KIWOOM_MOCK_START_AFTER_ID", "5457")
    monkeypatch.setenv("KIWOOM_MOCK_ORDER_ENABLED", "true")
    monkeypatch.setenv("KIWOOM_MOCK_MARGIN_ENABLED", "true")
    monkeypatch.setenv("KIWOOM_MOCK_CREDIT_ENABLED", "true")
    monkeypatch.setenv("KIWOOM_MOCK_STATUS_FILE", str(tmp_path / "status.json"))
    settings = ExecutorSettings.from_env()
    assert settings.enabled is True
    assert settings.start_after_id == 5457
    assert settings.margin_enabled is True
    assert settings.credit_enabled is True
    assert settings.start_at.utcoffset() == timedelta(hours=9)
    assert settings.start_at == datetime(2026, 7, 20, 8, 50, tzinfo=timezone(timedelta(hours=9)))
