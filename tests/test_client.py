import unittest

from kis_us_trader.client import KISClient, domestic_order_tr_id, domestic_symbol_code, order_tr_id
from kis_us_trader.config import KISConfig


class ClientTests(unittest.TestCase):
    def test_order_dry_run_does_not_need_token_or_network(self) -> None:
        client = KISClient(
            KISConfig(
                app_key="app",
                app_secret="secret",
                account_no="12345678",
                account_product_code="01",
                env="paper",
            )
        )

        result = client.order("buy", "AAPL", 1, "200.00", execute=False)

        self.assertTrue(result["dry_run"])
        self.assertEqual(result["tr_id"], "VTTT1002U")
        self.assertEqual(result["request"]["PDNO"], "AAPL")

    def test_order_tr_id_uses_live_and_paper_ids(self) -> None:
        self.assertEqual(order_tr_id("buy", "NASD", "live"), "TTTT1002U")
        self.assertEqual(order_tr_id("sell", "NASD", "live"), "TTTT1006U")
        self.assertEqual(order_tr_id("buy", "NASD", "paper"), "VTTT1002U")
        self.assertEqual(order_tr_id("sell", "NASD", "paper"), "VTTT1006U")

    def test_mock_mode_supports_quote_balance_and_execute_without_credentials(self) -> None:
        client = KISClient(KISConfig(app_key="", app_secret="", account_no="", env="mock"))

        quote = client.quote("AAPL")
        balance = client.balance()
        order = client.order("buy", "AAPL", 1, "200.00", execute=True)

        self.assertEqual(quote.symbol, "AAPL")
        self.assertTrue(quote.raw["mock"])
        self.assertEqual(balance["msg_cd"], "MOCK0000")
        self.assertTrue(order["mock"])

    def test_domestic_order_tr_ids_match_live_and_paper(self) -> None:
        self.assertEqual(domestic_order_tr_id("buy", "live"), "TTTC0012U")
        self.assertEqual(domestic_order_tr_id("sell", "live"), "TTTC0011U")
        self.assertEqual(domestic_order_tr_id("buy", "paper"), "VTTC0012U")
        self.assertEqual(domestic_order_tr_id("sell", "paper"), "VTTC0011U")

    def test_domestic_symbol_accepts_code_and_yahoo_suffix(self) -> None:
        self.assertEqual(domestic_symbol_code("005930"), "005930")
        self.assertEqual(domestic_symbol_code("005930.KS"), "005930")
        self.assertEqual(domestic_symbol_code("247540.KQ"), "247540")
        with self.assertRaises(ValueError):
            domestic_symbol_code("AAPL")

    def test_mock_domestic_api_flow_needs_no_credentials(self) -> None:
        client = KISClient(KISConfig(app_key="", app_secret="", account_no="", env="mock"))

        quote = client.domestic_quote("005930.KS")
        chart = client.domestic_minute_chart("005930")
        balance = client.domestic_balance()
        order = client.domestic_order("buy", "005930", 1, "87000", execute=True)

        self.assertEqual(quote.symbol, "005930")
        self.assertTrue(quote.raw["mock"])
        self.assertEqual(len(chart["points"]), 31)
        self.assertEqual(balance["msg_cd"], "MOCK0000")
        self.assertEqual(order["tr_id"], "VTTC0012U")
        self.assertEqual(order["request"]["PDNO"], "005930")
        self.assertEqual(order["market"], "KR")

        self.assertEqual(client.websocket_approval_key(), "mock-approval-key")
        self.assertEqual(client.domestic_buyable("005930", "87000")["output"]["nrcvb_buy_qty"], "10")
        self.assertEqual(client.domestic_executions()["msg_cd"], "MOCK0000")
        cancel = client.domestic_cancel_order("123", "456", 1, execute=True)
        self.assertEqual(cancel["tr_id"], "VTTC0013U")

        self.assertEqual(client.overseas_buyable("AAPL", "200")["msg_cd"], "MOCK0000")
        self.assertEqual(client.overseas_executions()["msg_cd"], "MOCK0000")
        overseas_cancel = client.overseas_cancel_order("AAPL", "123", 1, execute=True)
        self.assertEqual(overseas_cancel["tr_id"], "VTTT1004U")


if __name__ == "__main__":
    unittest.main()
