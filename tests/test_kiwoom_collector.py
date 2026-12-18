from decimal import Decimal

from kis_us_trader.collector import (
    US_SINGLE_STOCK_ETF_DETAILS,
    US_SINGLE_STOCK_ETF_SYMBOLS,
    KiwoomUSQuoteProvider,
    resolve_collection_symbols,
)


def test_us_provider_normalizes_quote_without_exposing_credentials():
    provider = object.__new__(KiwoomUSQuoteProvider)
    provider.request_interval = 0
    provider.exchange_cache = {}
    class Client:
        def us_quote(self, symbol, exchange):
            if exchange != "ND": raise RuntimeError("not found")
            return {"stk_cd": symbol, "stk_nm": "애플", "cur_prc": "+214.2500", "trde_qty": "100"}
    provider.client = Client()
    ticks = provider.fetch(["AAPL"])
    assert ticks[0].price == Decimal("214.2500")
    assert ticks[0].exchange == "KIWOOM_US"
    assert provider.exchange_cache["AAPL"] == "ND"


def test_us_provider_uses_explicit_exchange_without_discovery():
    provider = object.__new__(KiwoomUSQuoteProvider)
    provider.request_interval = 0
    provider.exchange_cache = {}
    calls = []

    class Client:
        def us_quote(self, symbol, exchange):
            calls.append((symbol, exchange))
            return {"stk_cd": symbol, "cur_prc": "50", "trde_qty": "1"}

    provider.client = Client()
    ticks = provider.fetch(["JPM:NY"])

    assert calls == [("JPM", "NY")]
    assert ticks[0].symbol == "JPM"


def test_us_provider_uses_kiwoom_class_share_notation():
    provider = object.__new__(KiwoomUSQuoteProvider)
    provider.request_interval = 0
    provider.exchange_cache = {}
    provider.yahoo_fallback = None
    calls = []

    class Client:
        def us_quote(self, symbol, exchange):
            calls.append((symbol, exchange))
            return {"stk_cd": symbol, "cur_prc": "500", "trde_qty": "1"}

    provider.client = Client()
    ticks = provider.fetch(["BRK.B:NY"])

    assert calls == [("BRK/B", "NY")]
    assert ticks[0].symbol == "BRK.B"


def test_us_provider_retries_kiwoom_rate_limit(monkeypatch):
    provider = object.__new__(KiwoomUSQuoteProvider)
    provider.request_interval = 0
    provider.rate_limit_retries = 2
    provider.rate_limit_retry_seconds = 0
    provider.exchange_cache = {}
    provider.yahoo_fallback = None
    calls = []

    class Client:
        def us_quote(self, symbol, exchange):
            calls.append((symbol, exchange))
            if len(calls) == 1:
                raise RuntimeError("허용된 API 요청 개수를 초과하였습니다[1700:rate]")
            return {"stk_cd": symbol, "cur_prc": "100", "trde_qty": "1"}

    provider.client = Client()
    ticks = provider.fetch(["AAPL:ND"])

    assert len(calls) == 2
    assert ticks[0].symbol == "AAPL"


def test_us_provider_does_not_fall_back_to_yahoo_for_unsupported_symbol():
    provider = object.__new__(KiwoomUSQuoteProvider)
    provider.request_interval = 0
    provider.exchange_cache = {}

    class Client:
        def us_quote(self, symbol, exchange):
            raise RuntimeError("해외주식 종목코드 오류[1903:unsupported]")

    provider.client = Client()

    assert provider.fetch(["BRK.B:NY"]) == []


def test_sp500_collection_universe_includes_directional_and_single_stock_etfs(monkeypatch):
    monkeypatch.setattr(
        "kis_us_trader.collector.fetch_sp500_constituents",
        lambda: [
            {"symbol": "AAPL", "exchange_code": "ND"},
            {"symbol": "JPM", "exchange_code": "NY"},
        ],
    )

    resolved = resolve_collection_symbols(["SP500"])

    assert resolved[:7] == ["AAPL:ND", "JPM:NY", "QQQ:ND", "TQQQ:ND", "SQQQ:ND", "SOXL:NY", "SOXS:NY"]
    assert all(f"{symbol}:ND" in resolved for symbol in US_SINGLE_STOCK_ETF_SYMBOLS)
    assert "AGPU:ND" in resolved
    assert "STIM:ND" in resolved
    assert resolved[-2:] == ["SNDQ", "SKHY:ND"]


def test_single_stock_etf_metadata_contains_balanced_pairs():
    assert len(US_SINGLE_STOCK_ETF_SYMBOLS) == 30
    assert US_SINGLE_STOCK_ETF_DETAILS["NVDU"]["underlying"] == "NVDA"
    assert US_SINGLE_STOCK_ETF_DETAILS["NVDU"]["direction"] == "long"
    assert US_SINGLE_STOCK_ETF_DETAILS["NVDD"]["direction"] == "inverse"
