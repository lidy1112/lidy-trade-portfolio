from __future__ import annotations

import unittest
from decimal import Decimal

from kis_us_trader.live_accounting import (
    StrategyPositionError,
    account_fill_sequence,
    normalize_execution_payload,
    normalize_execution_row,
)


class LiveAccountingTests(unittest.TestCase):
    def test_domestic_execution_normalizes_cumulative_fill(self) -> None:
        execution = normalize_execution_row(
            {
                "odno": "00012345",
                "sll_buy_dvsn_cd": "02",
                "pdno": "005930",
                "tot_ccld_qty": "3",
                "avg_prvs": "87100",
                "tot_ccld_amt": "261300",
                "ord_dt": "20260715",
                "ord_tmd": "093015",
                "tot_fee": "130",
                "tot_tax": "0",
            },
            "KR",
        )
        self.assertIsNotNone(execution)
        assert execution is not None
        self.assertEqual(execution.order_no, "00012345")
        self.assertEqual(execution.side, "buy")
        self.assertEqual(execution.symbol, "005930")
        self.assertEqual(execution.cumulative_qty, Decimal("3"))
        self.assertEqual(execution.cumulative_amount, Decimal("261300"))
        self.assertEqual(execution.fee_total, Decimal("130"))

    def test_overseas_payload_reads_output_array(self) -> None:
        rows = normalize_execution_payload(
            {
                "output": [
                    {
                        "odno": "777",
                        "sll_buy_dvsn_cd": "01",
                        "ovrs_pdno": "AAPL",
                        "ft_ccld_qty": "1.5",
                        "ft_ccld_unpr3": "210.25",
                        "ft_ccld_amt3": "315.375",
                        "ovrs_excg_cd": "NASD",
                        "tr_crcy_cd": "USD",
                    }
                ]
            },
            "US",
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].side, "sell")
        self.assertEqual(rows[0].exchange, "NASD")
        self.assertEqual(rows[0].cumulative_qty, Decimal("1.5"))

    def test_net_realized_pnl_includes_buy_and_sell_costs(self) -> None:
        results, position = account_fill_sequence(
            [
                {
                    "side": "buy",
                    "qty": Decimal("10"),
                    "price": Decimal("100"),
                    "gross_amount": Decimal("1000"),
                    "fee": Decimal("1"),
                    "tax": Decimal("0"),
                },
                {
                    "side": "sell",
                    "qty": Decimal("4"),
                    "price": Decimal("120"),
                    "gross_amount": Decimal("480"),
                    "fee": Decimal("0.5"),
                    "tax": Decimal("0"),
                },
            ]
        )
        self.assertEqual(results[1]["allocated_cost"], Decimal("400.4"))
        self.assertEqual(results[1]["net_proceeds"], Decimal("479.5"))
        self.assertEqual(results[1]["realized_pnl"], Decimal("79.1"))
        self.assertEqual(position["quantity"], Decimal("6"))
        self.assertEqual(position["cost_basis"], Decimal("600.6"))
        self.assertEqual(position["avg_cost"], Decimal("100.1"))

    def test_same_symbol_can_have_independent_strategy_costs(self) -> None:
        _, strategy_a = account_fill_sequence(
            [{"side": "buy", "qty": 2, "price": 100, "fee": 1, "tax": 0}]
        )
        _, strategy_b = account_fill_sequence(
            [{"side": "buy", "qty": 2, "price": 120, "fee": 1, "tax": 0}]
        )
        self.assertEqual(strategy_a["avg_cost"], Decimal("100.5"))
        self.assertEqual(strategy_b["avg_cost"], Decimal("120.5"))

    def test_strategy_cannot_sell_another_strategys_inventory(self) -> None:
        with self.assertRaises(StrategyPositionError):
            account_fill_sequence(
                [
                    {"side": "buy", "qty": 1, "price": 100, "fee": 0, "tax": 0},
                    {"side": "sell", "qty": 2, "price": 110, "fee": 0, "tax": 0},
                ]
            )


if __name__ == "__main__":
    unittest.main()
