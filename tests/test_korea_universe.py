from decimal import Decimal

from kis_us_trader.collector import KOREA_FIXED_TARGETS, filter_korea_momentum_rows
from kis_us_trader import paper


def _row(symbol: str, market: str, *, price: int = 10_000, change: float = 3.0, volume: int = 500_000, **extra):
    return {
        "symbol": f"{symbol}.{'KS' if market == 'KOSPI' else 'KQ'}",
        "code": symbol,
        "exchange": "KIWOOM",
        "market": market,
        "name": symbol,
        "last": price,
        "change_percent": change,
        "volume": volume,
        **extra,
    }


def test_korea_momentum_universe_filters_chases_and_low_turnover(monkeypatch):
    monkeypatch.setenv("PAPER_KR_DYNAMIC_MIN_PRICE", "1000")
    monkeypatch.setenv("PAPER_KR_DYNAMIC_MAX_CHANGE", "15")
    monkeypatch.setenv("PAPER_KR_DYNAMIC_MIN_TRADE_VALUE", "1000000000")
    rows = [
        _row("100001", "KOSPI"),
        _row("100002", "KOSDAQ", price=2_000),
        _row("100003", "KOSPI", price=900),
        _row("100004", "KOSPI", change=16),
        _row("100005", "KOSPI", price=2_000, volume=10_000),
        _row("100006", "KOSDAQ", trading_halt="Y"),
    ]

    result = filter_korea_momentum_rows(rows, limit=30)

    assert [row["symbol"] for row in result] == ["100001.KS", "100002.KQ"]


def test_korea_momentum_universe_keeps_market_buckets(monkeypatch):
    monkeypatch.setenv("PAPER_KR_DYNAMIC_KOSPI_LIMIT", "1")
    monkeypatch.setenv("PAPER_KR_DYNAMIC_KOSDAQ_LIMIT", "1")
    rows = [_row(f"20000{i}", "KOSPI", change=5 - i) for i in range(3)]
    rows += [_row(f"30000{i}", "KOSDAQ", change=4 - i) for i in range(3)]

    result = filter_korea_momentum_rows(rows, limit=30)

    assert {row["market"] for row in result} == {"KOSPI", "KOSDAQ"}
    assert len(result) == 2


def test_korea_fixed_targets_include_core_and_hedge_sleeves():
    symbols = {row["symbol"] for row in KOREA_FIXED_TARGETS}

    assert {"005930.KS", "000660.KS", "069500.KS", "091160.KS"} <= symbols
    assert {"122630.KS", "114800.KS", "252670.KS"} <= symbols
    assert paper.korea_universe_role("005930.KS") == "core"
    assert paper.korea_universe_role("252670.KS") == "hedge"
    assert paper.korea_universe_role("348370.KQ") == "momentum"


def test_korea_minimum_entry_price_is_configurable(monkeypatch):
    monkeypatch.setenv("PAPER_KR_MIN_ENTRY_PRICE", "1000")
    metrics = {
        "last": 2_000,
        "confirmed_5m": True,
        "trend_60m": 1.2,
        "momentum_15m": 0.7,
        "momentum_5m": 0.4,
    }

    from kis_us_trader.market_strategy import market_entry_allowed

    assert market_entry_allowed("KR", metrics, symbol="123456.KQ", inverse_symbols=set(), defensive_market=False)


def test_korea_role_allocation_reserves_weight_for_core(monkeypatch):
    monkeypatch.setenv("PAPER_KR_CORE_POSITION_MULTIPLIER", "1.0")
    monkeypatch.setenv("PAPER_KR_MOMENTUM_POSITION_MULTIPLIER", "0.75")
    strategy = paper.StrategyConfig(account_id="allocation", name="scalp-fast", market="KR")
    core = paper.Candidate("005930.KS", "KIWOOM", "HOT", Decimal("10"), Decimal("100000"), {})
    momentum = paper.Candidate("348370.KQ", "KIWOOM", "HOT", Decimal("10"), Decimal("100000"), {})

    assert paper.position_size_multiplier_for_candidate(strategy, core, {"position_size_multiplier": 1}) == Decimal("1")
    assert paper.position_size_multiplier_for_candidate(strategy, momentum, {"position_size_multiplier": 1}) == Decimal("0.75")
