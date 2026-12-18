from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from kiwoom_trader.us_mock_executor import (
    KiwoomUSMockExecutor,
    USPaperTrade,
    USExecutorSettings,
    US_EXCHANGE_OVERRIDES,
    extract_order_no,
    execution_fill_state,
    integer_quantity,
    merge_order_fill_state,
    normalize_exchange,
    normalize_symbol,
    us_execution_trades,
    us_account_snapshot,
    broker_position_allocations,
    broker_ledger_realized_pnl,
    broker_capped_sellable_quantity,
    reconciled_position_highest_price,
    strategy_cash_allocations,
    _execution_timestamp,
    build_limit_retry_trade,
)


def test_us_symbol_and_exchange_normalization():
    assert normalize_symbol("BRK.B") == "BRK/B"
    assert normalize_exchange("NASDAQ") == "ND"
    assert normalize_exchange("NYSE") == "NY"
    assert normalize_exchange("AMEX") == "NA"
    assert normalize_exchange("KIWOOM_US") == ""


def test_limit_retry_reuses_validated_broker_exchange():
    trade = USPaperTrade(
        paper_trade_id=1,
        account_id="paper-breakout",
        timestamp=datetime.now(timezone.utc),
        side="BUY",
        symbol="AMUU",
        exchange="KIWOOM_US",
        quantity=Decimal("25"),
        reference_price=Decimal("243.02"),
        reason="entry",
        strategy_snapshot={},
    )

    retried = build_limit_retry_trade(trade, Decimal("25"), Decimal("242.90"), "ND")

    assert retried.exchange == "ND"
    assert retried.reference_price == Decimal("242.90")


def test_strategy_cash_allocations_follow_broker_balance_and_reserve_pending_buys():
    allocations = strategy_cash_allocations(
        Decimal("80000"),
        Decimal("100000"),
        {
            "paper-scalp": Decimal("25000"),
            "paper-trend": Decimal("25000"),
            "paper-conservative": Decimal("25000"),
            "paper-breakout": Decimal("25000"),
        },
        {
            "paper-scalp": Decimal("5000"),
            "paper-trend": Decimal("5000"),
            "paper-conservative": Decimal("5000"),
            "paper-breakout": Decimal("5000"),
        },
        {"paper-scalp": Decimal("3000")},
    )

    assert allocations["paper-scalp"] == Decimal("17000")
    assert allocations["paper-trend"] == Decimal("20000")
    assert allocations["paper-conservative"] == Decimal("20000")
    assert allocations["paper-breakout"] == Decimal("20000")


def test_new_broker_cost_basis_discards_provisional_quote_high():
    assert reconciled_position_highest_price(
        Decimal("256.438155"),
        Decimal("256.438155"),
        Decimal("254.8000"),
        Decimal("255.1200"),
        previously_reconciled=False,
    ) == Decimal("255.1200")


def test_unchanged_broker_cost_basis_preserves_confirmed_high():
    assert reconciled_position_highest_price(
        Decimal("260"),
        Decimal("254.8"),
        Decimal("254.8"),
        Decimal("255.12"),
        previously_reconciled=True,
    ) == Decimal("260")


def test_execution_time_rolls_back_at_kst_midnight():
    reference = datetime(2026, 7, 22, 0, 1, 0, tzinfo=timezone(timedelta(hours=9)))

    timestamp = _execution_timestamp({"cntr_time": "23:56:30"}, reference)

    assert timestamp == datetime(2026, 7, 21, 23, 56, 30, tzinfo=timezone(timedelta(hours=9)))


def test_direxion_orcl_etfs_use_nasdaq_exchange_code():
    # ORCU/ORCS are Nasdaq-listed; sending them as NY produces Kiwoom 1903.
    assert US_EXCHANGE_OVERRIDES["ORCU"] == "ND"
    assert US_EXCHANGE_OVERRIDES["ORCS"] == "ND"


def test_known_nyse_stocks_override_generic_nasdaq_candidate_code():
    assert US_EXCHANGE_OVERRIDES["FDXF"] == "NY"
    assert US_EXCHANGE_OVERRIDES["RTX"] == "NY"
    assert US_EXCHANGE_OVERRIDES["GLW"] == "NY"


def test_preserved_snapshot_exchange_wins_over_rejected_attempt_cache():
    executor = object.__new__(KiwoomUSMockExecutor)
    executor.exchange_cache = {"VST": "ND"}
    trade = USPaperTrade(
        paper_trade_id=1,
        account_id="paper-conservative",
        timestamp=datetime.now(timezone.utc),
        side="SELL",
        symbol="VST",
        exchange="ND",
        quantity=Decimal("56"),
        reference_price=Decimal("166.70"),
        reason="manual-close",
        strategy_snapshot={"exchange": "NY"},
    )

    assert executor.resolve_exchange(trade) == "NY"
    assert executor.exchange_cache["VST"] == "NY"


def test_us_executor_refuses_fractional_quantity():
    assert integer_quantity(Decimal("3")) == 3
    with pytest.raises(ValueError, match="positive integer"):
        integer_quantity(Decimal("3.1"))


def test_protective_exit_reasons_use_market_order_path():
    assert KiwoomUSMockExecutor._is_protective_exit("stop-loss -0.500%")
    assert KiwoomUSMockExecutor._is_protective_exit("trailing-stop")
    assert KiwoomUSMockExecutor._is_protective_exit("mandatory liquidation")
    assert KiwoomUSMockExecutor._is_protective_exit("manual-close")


def test_broker_position_allocation_ignores_unfilled_paper_sells():
    allocations = broker_position_allocations(
        [{"symbol": "INTC", "quantity": Decimal("33"), "avg_price": Decimal("99.22"), "exchange": "ND"}],
        [
            {"account_id": "paper-breakout", "side": "BUY", "symbol": "INTC", "quantity": Decimal("67"), "status": "FILLED"},
            {"account_id": "paper-breakout", "side": "SELL", "symbol": "INTC", "quantity": Decimal("33"), "status": "SUBMITTED"},
            {"account_id": "paper-breakout", "side": "SELL", "symbol": "INTC", "quantity": Decimal("34"), "status": "FILLED"},
        ],
    )
    assert allocations[("paper-breakout", "INTC")]["quantity"] == Decimal("33")
    assert allocations[("paper-breakout", "INTC")]["avg_price"] == Decimal("99.22")


def test_confirmed_cross_strategy_sell_never_creates_negative_ownership():
    allocations = broker_position_allocations(
        [{"symbol": "NVDA", "quantity": Decimal("22"), "avg_price": Decimal("213"), "exchange": "ND"}],
        [
            {"account_id": "paper-conservative", "side": "BUY", "symbol": "NVDA", "quantity": Decimal("71"), "status": "FILLED"},
            {"account_id": "paper-trend", "side": "BUY", "symbol": "NVDA", "quantity": Decimal("73"), "status": "FILLED"},
            {"account_id": "paper-conservative", "side": "SELL", "symbol": "NVDA", "quantity": Decimal("122"), "status": "FILLED"},
        ],
    )

    assert ("paper-conservative", "NVDA") not in allocations
    assert allocations[("paper-trend", "NVDA")]["quantity"] == Decimal("22")


def test_sellable_quantity_never_exceeds_visible_broker_inventory():
    assert broker_capped_sellable_quantity(
        ledger_available=Decimal("1"),
        paper_available=Decimal("1"),
        strategy_pending_sells=Decimal("0"),
        broker_available=Decimal("0"),
        broker_pending_sells=Decimal("0"),
    ) == Decimal("0")


def test_manual_close_uses_broker_inventory_after_local_position_is_consumed():
    assert broker_capped_sellable_quantity(
        ledger_available=Decimal("347"),
        paper_available=Decimal("0"),
        strategy_pending_sells=Decimal("0"),
        broker_available=Decimal("466"),
        broker_pending_sells=Decimal("0"),
        broker_authoritative=True,
    ) == Decimal("466")


def test_sellable_quantity_reserves_other_strategy_open_sells():
    assert broker_capped_sellable_quantity(
        ledger_available=Decimal("1"),
        paper_available=Decimal("1"),
        strategy_pending_sells=Decimal("0"),
        broker_available=Decimal("4"),
        broker_pending_sells=Decimal("3"),
    ) == Decimal("1")


def test_us_order_number_supports_kiwoom_shapes():
    assert extract_order_no({"ord_no": "12345"}) == "12345"
    assert extract_order_no({"output": {"ODNO": "54321"}}) == "54321"
    assert extract_order_no({}) == ""


def test_execution_fill_does_not_treat_accepted_order_quantity_as_fill():
    filled, remaining, status = execution_fill_state(
        {"cntr_qty": "0", "cnfm_qty": "18", "ord_remnq": "0", "ord_stat": "접수"},
        Decimal("18"),
    )

    assert filled == Decimal("0")
    assert remaining == Decimal("18")
    assert status == "SUBMITTED"


def test_retry_fill_tracking_is_idempotent_per_broker_order():
    fills, total = merge_order_fill_state({}, "000001", Decimal("83"))
    fills, total = merge_order_fill_state(fills, "000001", Decimal("91"))
    fills, repeated_total = merge_order_fill_state(fills, "000001", Decimal("91"))
    fills, replacement_total = merge_order_fill_state(fills, "000002", Decimal("7"))

    assert total == Decimal("91")
    assert repeated_total == Decimal("91")
    assert replacement_total == Decimal("98")
    assert fills == {"000001": "91", "000002": "7"}


def test_reconcile_execution_updates_only_latest_reused_order_number():
    class Cursor:
        def __init__(self):
            self.executions = []
            self._result = None

        def execute(self, query, params=()):
            self.executions.append((" ".join(query.split()), params))
            if query.lstrip().startswith("SELECT id,COALESCE"):
                self._result = (
                    1238,
                    Decimal("353"),
                    Decimal("0"),
                    {"current_quantity": "353", "filled_before_attempt": "0"},
                    {},
                    "SUBMITTED",
                    [],
                    {},
                )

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
        def us_executions(self):
            return {
                "result_list": [
                    {
                        "ord_no": "000004639",
                        "stk_cd": "MUD",
                        "cntr_qty": "353",
                        "cntr_uv": "11.1550",
                    }
                ]
            }

    executor = object.__new__(KiwoomUSMockExecutor)
    executor.conn = Connection()
    executor.client = Client()

    executor.reconcile_executions()

    queries = executor.conn.cursor_instance.executions
    update_query, update_params = queries[-1]
    assert "WHERE id=%s" in update_query
    assert "WHERE order_no=%s" not in update_query
    assert update_params[0] == "FILLED"
    assert update_params[2] == Decimal("353")
    assert update_params[6] == 1238
    assert executor.conn.committed is True


def test_partially_filled_order_owns_only_confirmed_broker_inventory():
    allocations = broker_position_allocations(
        [{"symbol": "AVL", "quantity": Decimal("91"), "avg_price": Decimal("46.7"), "exchange": "ND"}],
        [
            {
                "account_id": "paper-scalp",
                "side": "BUY",
                "symbol": "AVL",
                "quantity": Decimal("91"),
                "status": "PARTIALLY_FILLED",
            }
        ],
    )

    assert allocations[("paper-scalp", "AVL")]["quantity"] == Decimal("91")


def test_realized_pnl_uses_durable_partial_fill_not_original_intent():
    realized = broker_ledger_realized_pnl(
        [
            {
                "side": "BUY",
                "symbol": "AVL",
                "original_quantity": Decimal("98"),
                "filled_quantity": Decimal("91"),
                "reference_price": Decimal("46.6986"),
                "status": "PARTIALLY_FILLED",
                "response": {},
            },
            {
                "side": "SELL",
                "symbol": "AVL",
                "original_quantity": Decimal("91"),
                "filled_quantity": Decimal("91"),
                "reference_price": Decimal("47"),
                "status": "FILLED",
                "response": {"execution": {"stk_cd": "AVL", "cntr_uv": "47.0345"}},
            },
        ]
    )

    assert realized == Decimal("91") * (Decimal("47.0345") - Decimal("46.6986"))


def test_us_settings_require_cutover_and_use_kst(monkeypatch, tmp_path):
    monkeypatch.delenv("KIWOOM_US_MOCK_START_AT", raising=False)
    with pytest.raises(ValueError, match="START_AT"):
        USExecutorSettings.from_env()

    monkeypatch.setenv("KIWOOM_US_MOCK_START_AT", "2026-07-20T09:00:00")
    monkeypatch.setenv("KIWOOM_US_MOCK_START_AFTER_ID", "5654")
    monkeypatch.setenv("KIWOOM_US_MOCK_ORDER_ENABLED", "true")
    monkeypatch.setenv("KIWOOM_US_MOCK_STATUS_FILE", str(tmp_path / "status.json"))
    settings = USExecutorSettings.from_env()
    assert settings.enabled is True
    assert settings.start_after_id == 5654
    assert settings.start_at == datetime(
        2026, 7, 20, 9, 0, tzinfo=timezone(timedelta(hours=9))
    )
    assert settings.limit_order_timeout_seconds == 30
    assert settings.limit_order_max_retries == 3


def test_stale_limit_retry_keeps_only_partial_remainder():
    row = (
        1, "paper-scalp", "sell", "AAPL", "ND", Decimal("10"), Decimal("100"),
        "rebalance", {}, {"execution": {"ord_remnq": "3"}}, "PARTIAL", "123",
    )
    assert KiwoomUSMockExecutor.remaining_order_quantity(row) == Decimal("3")


def test_us_account_snapshot_parses_usd_cash_and_positions():
    class Client:
        def us_deposit(self):
            return {
                "result_list": [
                    {"crnc_code": "USD", "ord_psbl_amt": "50000.25"},
                    {"crnc_code": "KRW", "ord_psbl_amt": "1000000"},
                ],
                "return_code": 0,
                "return_msg": "정상",
            }

        def us_balance(self):
            return {
                "tot_evlt_amt": "1000.00",
                "tot_prch_amt": "900.00",
                "tot_pl_amt": "100.00",
                "tot_pl_rt": "11.11",
                "result_list": [
                    {
                        "stex_tp": "ND",
                        "stk_cd": "AAPL",
                        "stk_nm": "Apple",
                        "rmnd_qty": "3",
                        "avg_prc": "300",
                        "cur_prc": "333.3333",
                        "evlt_amt": "1000",
                        "evlt_pl": "100",
                        "pl_rt": "11.11",
                    }
                ],
                "return_code": 0,
                "return_msg": "정상",
            }

        def us_executions(self):
            return {"result_list": []}

    snapshot = us_account_snapshot(Client())
    assert snapshot["ready"] is True
    assert snapshot["cash"] == Decimal("50000.25")
    assert snapshot["equity"] == Decimal("51000.25")
    assert snapshot["positions"][0]["quantity"] == Decimal("3")


def test_us_cash_amount_supports_kiwoom_foreign_currency_fields():
    class Client:
        def us_deposit(self):
            return {
                "result_list": [{"crnc_code": "USD", "fc_ord_alowa": "100000.000"}],
                "return_msg": "정상",
            }

        def us_balance(self):
            return {"tot_evlt_amt": "0", "result_list": [], "return_msg": "정상"}

        def us_executions(self):
            return {"result_list": []}

    assert us_account_snapshot(Client())["cash"] == Decimal("100000")


def test_us_account_snapshot_uses_configured_capital_for_equity():
    class Client:
        def us_deposit(self):
            return {
                "result_list": [{"crnc_code": "USD", "fc_entra": "100000", "fc_ord_alowa": "60000"}],
                "return_msg": "정상",
            }

        def us_balance(self):
            return {
                "tot_evlt_amt": "40000",
                "tot_pl_amt": "-250",
                "result_list": [
                    {
                        "stex_tp": "ND",
                        "stk_cd": "AAPL",
                        "frgn_stk_nm": "Apple",
                        "poss_qty": "100",
                        "frgn_stk_book_uv": "402.50",
                        "now_pric": "400",
                        "evlt_amt": "40000",
                        "pl_amt": "-250",
                    }
                ],
                "return_msg": "정상",
            }

        def us_executions(self):
            return {"result_list": []}

    snapshot = us_account_snapshot(Client(), starting_equity=Decimal("100000"))
    assert snapshot["starting_equity"] == Decimal("100000")
    assert snapshot["equity"] == Decimal("99750")
    assert snapshot["return_pct"] == Decimal("-0.25")
    assert snapshot["orderable_cash"] == Decimal("60000")
    assert snapshot["deposit_balance"] == Decimal("100000")
    assert snapshot["settlement_pending"] == Decimal("-250")


def test_us_account_snapshot_does_not_keep_stale_position_pnl_after_close():
    class Client:
        def us_deposit(self):
            return {
                "result_list": [
                    {
                        "crnc_code": "USD",
                        "fc_entra": "93243.266",
                        "fc_pymn_alowa": "90000",
                        "fc_booka": "98600.988",
                        "fc_ord_alowa": "93243.266",
                    }
                ],
                "return_msg": "정상",
            }

        def us_balance(self):
            return {
                "tot_evlt_amt": "0",
                "tot_pl_amt": "5357.722",
                "result_list": [],
                "return_msg": "정상",
            }

        def us_executions(self):
            return {"result_list": []}

    snapshot = us_account_snapshot(Client(), starting_equity=Decimal("100000"))

    assert snapshot["positions"] == []
    assert snapshot["unrealized_pnl"] == Decimal("0")
    assert snapshot["total_pnl"] == Decimal("0")
    assert snapshot["equity"] == Decimal("100000")
    assert snapshot["settlement_pending"] == Decimal("6756.734")
    assert snapshot["withdrawable_cash"] == Decimal("90000")
    assert snapshot["ledger_cash"] == Decimal("98600.988")


def test_us_execution_trades_rebuild_average_entry_for_sell():
    trades = us_execution_trades(
        {
            "result_list": [
                {"sll_buy_dvsn_cd": "01", "stk_cd": "AAPL", "cntr_qty": "2", "cntr_pric": "100", "cntr_tm": "20260720100000", "ord_no": "1"},
                {"sll_buy_dvsn_cd": "01", "stk_cd": "AAPL", "cntr_qty": "2", "cntr_pric": "110", "cntr_tm": "20260720100100", "ord_no": "2"},
                {"sll_buy_dvsn_cd": "02", "stk_cd": "AAPL", "cntr_qty": "3", "cntr_pric": "120", "cntr_tm": "20260720100200", "ord_no": "3"},
            ]
        }
    )

    sell = next(row for row in trades if row["side"] == "SELL")
    assert sell["symbol"] == "AAPL"
    assert sell["entry_price"] == Decimal("105")
    assert sell["realized_pnl"] == Decimal("45")


def test_us_execution_trades_parses_official_kiwoom_overseas_fields():
    trades = us_execution_trades(
        {
            "result_list": [
                {
                    "ord_no": "000000802",
                    "stex_nm": "나스닥",
                    "stk_cd": "MUU",
                    "frgn_stk_nm": "DIREXION MU DAILY 2X",
                    "slby_tp": "2",
                    "slby_tp_nm": "매수",
                    "ord_qty": "000000000082",
                    "ord_uv": "30.1500",
                    "cntr_qty": "000000000082",
                    "cntr_uv": "29.5600",
                    "ord_time": "22:51:42",
                    "cntr_time": "22:51:43",
                }
            ]
        }
    )
    assert len(trades) == 1
    assert trades[0]["side"] == "BUY"
    assert trades[0]["symbol"] == "MUU"
    assert trades[0]["name"] == "DIREXION MU DAILY 2X"
    assert trades[0]["price"] == Decimal("29.5600")


def test_us_account_snapshot_waits_when_mock_account_has_no_data():
    class Client:
        def us_deposit(self):
            return {"krw_entra": "0", "result_list": [], "return_msg": "모의투자 해당조회내역이 없습니다."}

        def us_balance(self):
            return {"tot_evlt_amt": "0", "result_list": [], "return_msg": "모의투자 해당조회내역이 없습니다."}

    assert us_account_snapshot(Client())["ready"] is False
