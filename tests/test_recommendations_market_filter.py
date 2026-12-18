from types import SimpleNamespace

from kis_us_trader import server


MIXED_TICKS = [
    {"symbol": "AAPL", "exchange": "NAS"},
    {"symbol": "BRK.B", "exchange": "NYS"},
    {"symbol": "005930.KS", "exchange": "KIWOOM"},
    {"symbol": "247540.KQ", "exchange": "KIWOOM"},
]


class FakeSink:
    def __init__(self, _database_url):
        pass

    def latest_ticks(self, _symbols):
        return list(MIXED_TICKS)

    def close(self):
        pass


def configure_fallback(monkeypatch):
    monkeypatch.setattr(server, "PostgresSink", FakeSink)
    monkeypatch.setattr(
        server,
        "minute_chart_payload",
        lambda *_args, **_kwargs: {"provider": "test", "points": []},
    )
    return SimpleNamespace(database_url="postgresql://test")


def test_market_tick_rows_separates_korea_and_us_symbols():
    assert [row["symbol"] for row in server.market_tick_rows(MIXED_TICKS, "KR")] == ["005930.KS", "247540.KQ"]
    assert [row["symbol"] for row in server.market_tick_rows(MIXED_TICKS, "US")] == ["AAPL", "BRK.B"]


def test_korea_recommendations_fallback_never_includes_us_symbols(monkeypatch):
    state = configure_fallback(monkeypatch)
    monkeypatch.setattr(server, "fetch_korea_top_gainers", lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("no credentials")))

    payload = server.recommendations_payload(state, "", "KR")

    symbols = [row["symbol"] for row in payload["candidates"]]
    assert payload["market"] == "KR"
    assert payload["universe_source"] == "PostgreSQL KR fallback"
    assert "005930.KS" in symbols
    assert "247540.KQ" in symbols
    assert "AAPL" not in symbols
    assert all(server.is_korea_market_symbol(symbol) for symbol in symbols)


def test_us_recommendations_fallback_never_includes_korea_symbols(monkeypatch):
    state = configure_fallback(monkeypatch)
    monkeypatch.setattr(server, "fetch_sp500_constituents", lambda: (_ for _ in ()).throw(RuntimeError("offline")))

    payload = server.recommendations_payload(state, "", "US")

    symbols = [row["symbol"] for row in payload["candidates"]]
    assert payload["market"] == "US"
    assert payload["universe_source"] == "PostgreSQL US fallback"
    assert symbols == ["AAPL", "BRK.B"]
    assert all(not server.is_korea_market_symbol(symbol) for symbol in symbols)


def test_us_recommendations_use_sp500_and_scan_database_with_one_sink(monkeypatch):
    class SP500Sink:
        instances = 0

        def __init__(self, _database_url):
            self.__class__.instances += 1

        def bars(self, symbol, limit=480):
            assert limit == 480
            return [{"time": server.datetime.now(server.KST).isoformat(), "price": 100, "symbol": symbol}]

        def close(self):
            pass

    monkeypatch.setattr(server, "PostgresSink", SP500Sink)
    monkeypatch.setattr(
        server,
        "fetch_sp500_constituents",
        lambda: [
            {"symbol": "AAPL", "name": "Apple Inc."},
            {"symbol": "BRK.B", "name": "Berkshire Hathaway Inc."},
        ],
    )

    payload = server.recommendations_payload(SimpleNamespace(database_url="postgresql://test"), "", "US")

    assert payload["strategy"] == "sp500-60m-realtime"
    assert payload["universe_source"].startswith("State Street SPY 일일 보유내역 · S&P 500 2개")
    assert [row["symbol"] for row in payload["candidates"][:2]] == ["AAPL", "BRK.B"]
    assert payload["candidates"][0]["name"] == "Apple Inc."
    assert payload["top"]["symbol"] == "AAPL"
    assert next(row for row in payload["candidates"] if row["symbol"] == "SNDQ")["watch_only"] is True
    nvdu = next(row for row in payload["candidates"] if row["symbol"] == "NVDU")
    assert nvdu["name"] == "Direxion Daily NVDA Bull 2X ETF"
    assert nvdu["instrument_type"] == "single_stock_etf"
    assert nvdu["underlying"] == "NVDA"
    assert nvdu["direction"] == "long"
    assert SP500Sink.instances == 1
