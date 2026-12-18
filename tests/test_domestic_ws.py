from __future__ import annotations

import unittest

from kis_us_trader.domestic_ws import EXECUTION_FIELDS, parse_execution_message, subscription_message


class DomesticWebSocketTests(unittest.TestCase):
    def test_parses_official_execution_wire_format(self) -> None:
        values = {field: "0" for field in EXECUTION_FIELDS}
        values.update(
            {
                "symbol": "005930",
                "time": "101530",
                "price": "87000",
                "bid": "86900",
                "ask": "87000",
                "accumulated_volume": "123456",
                "business_date": "20260723",
            }
        )
        wire = "^".join(values[field] for field in EXECUTION_FIELDS)

        rows = parse_execution_message(f"0|H0STCNT0|001|{wire}")

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].symbol, "005930")
        self.assertEqual(str(rows[0].price), "87000")
        self.assertEqual(str(rows[0].volume), "123456")
        self.assertEqual(rows[0].ts.isoformat(), "2026-07-23T10:15:30+09:00")

    def test_subscription_uses_approval_key_and_code(self) -> None:
        message = subscription_message("approval", "005930.KS")
        self.assertIn('"tr_id": "H0STCNT0"', message)
        self.assertIn('"tr_key": "005930"', message)
        self.assertIn('"approval_key": "approval"', message)


if __name__ == "__main__":
    unittest.main()
