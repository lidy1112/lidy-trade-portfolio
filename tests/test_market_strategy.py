from decimal import Decimal

from kis_us_trader.market_strategy import candidate_sort_key, market_entry_allowed
from kis_us_trader.paper import KR_STRATEGIES, STRATEGIES


BASE = {
    "last": 10_000,
    "confirmed_5m": True,
    "regular_session_5m_ready": True,
    "trend_60m": 1.2,
    "momentum_15m": 0.7,
    "momentum_5m": 0.4,
    "volume_spike": 1.1,
    "volatility_60m": 0.5,
}


def test_four_strategies_are_configured_per_market():
    assert len(STRATEGIES) == 4
    assert len(KR_STRATEGIES) == 4
    assert len({strategy.account_id for strategy in (*STRATEGIES, *KR_STRATEGIES)}) == 8
    assert "pullback-confirm" not in {strategy.name for strategy in (*STRATEGIES, *KR_STRATEGIES)}


def test_korea_direction_follows_market_regime():
    inverse = {"252670.KS"}
    assert market_entry_allowed("KR", BASE, symbol="005930.KS", inverse_symbols=inverse, defensive_market=False)
    assert not market_entry_allowed("KR", BASE, symbol="252670.KS", inverse_symbols=inverse, defensive_market=False)
    assert market_entry_allowed("KR", BASE, symbol="252670.KS", inverse_symbols=inverse, defensive_market=True)
    assert not market_entry_allowed("KR", BASE, symbol="005930.KS", inverse_symbols=inverse, defensive_market=True)


def test_market_profiles_reject_late_chases():
    kr_extended = {**BASE, "momentum_5m": 3.1}
    us_extended = {**BASE, "momentum_5m": 2.1}
    assert not market_entry_allowed("KR", kr_extended, symbol="005930.KS", inverse_symbols=set(), defensive_market=False)
    assert not market_entry_allowed("US", us_extended, symbol="AAPL", inverse_symbols=set(), defensive_market=False)


def test_us_bearish_context_allows_only_inverse_entries():
    inverse = {"SQQQ", "SOXS"}
    assert not market_entry_allowed("US", BASE, symbol="AAPL", inverse_symbols=inverse, defensive_market=True)
    assert market_entry_allowed("US", BASE, symbol="SQQQ", inverse_symbols=inverse, defensive_market=True)


def test_us_bearish_inverse_uses_relaxed_momentum_ceiling(monkeypatch):
    monkeypatch.setenv("PAPER_US_AGGRESSIVE_INVERSE_MAX_MOMENTUM_5M", "3.0")
    inverse = {"SQQQ", "SOXS"}
    confirmed_inverse = {**BASE, "momentum_5m": 2.65}
    too_extended = {**BASE, "momentum_5m": 3.01}

    assert market_entry_allowed(
        "US",
        confirmed_inverse,
        symbol="SOXS",
        inverse_symbols=inverse,
        defensive_market=True,
    )
    assert not market_entry_allowed(
        "US",
        too_extended,
        symbol="SOXS",
        inverse_symbols=inverse,
        defensive_market=True,
    )


def test_us_inverse_override_allows_early_strength_up_to_three_percent():
    inverse = {"SQQQ", "SOXS"}
    early_inverse = {**BASE, "confirmed_5m": False, "momentum_5m": 2.65}

    assert not market_entry_allowed(
        "US",
        early_inverse,
        symbol="SOXS",
        inverse_symbols=inverse,
        defensive_market=True,
    )
    assert market_entry_allowed(
        "US",
        early_inverse,
        symbol="SOXS",
        inverse_symbols=inverse,
        defensive_market=True,
        opening_override=True,
        max_momentum_5m_pct=Decimal("3.0"),
    )


def test_us_waits_for_first_completed_regular_five_minute_bar():
    opening = {**BASE, "regular_session_5m_ready": False}

    assert not market_entry_allowed("US", opening, symbol="AAPL", inverse_symbols=set(), defensive_market=False)


def test_korea_rejects_low_price_non_inverse_names():
    cheap = {**BASE, "last": 4_999}
    assert not market_entry_allowed("KR", cheap, symbol="123456.KQ", inverse_symbols=set(), defensive_market=False)
    assert market_entry_allowed(
        "KR",
        cheap,
        symbol="123456.KQ",
        inverse_symbols=set(),
        defensive_market=False,
        allow_low_price=True,
    )


def test_korea_opening_override_bypasses_only_unavailable_momentum_confirmation():
    opening = {
        **BASE,
        "confirmed_5m": False,
        "trend_60m": None,
        "momentum_5m": None,
    }
    assert market_entry_allowed(
        "KR",
        opening,
        symbol="005930.KS",
        inverse_symbols={"114800.KS"},
        defensive_market=False,
        opening_override=True,
    )
    assert not market_entry_allowed(
        "KR",
        opening,
        symbol="005930.KS",
        inverse_symbols={"114800.KS"},
        defensive_market=True,
        opening_override=True,
    )


def test_korea_provisional_override_bypasses_only_closed_bar_confirmation():
    provisional = {**BASE, "confirmed_5m": False, "trend_60m": 0.4, "momentum_15m": 0.3, "momentum_5m": 0.2}

    assert market_entry_allowed(
        "KR",
        provisional,
        symbol="005930.KS",
        inverse_symbols=set(),
        defensive_market=False,
        provisional_override=True,
    )


def test_market_candidate_ranking_uses_different_characteristics():
    steady = {**BASE, "trend_60m": 2.0, "momentum_15m": 1.0, "momentum_5m": 0.2, "volatility_60m": 0.2}
    bursty = {**BASE, "trend_60m": 0.8, "momentum_15m": 0.4, "momentum_5m": 1.0, "volatility_60m": 1.2}
    assert candidate_sort_key("US", steady, Decimal("10")) > candidate_sort_key("US", bursty, Decimal("10"))
    assert candidate_sort_key("KR", bursty, Decimal("10")) > candidate_sort_key("KR", steady, Decimal("10"))
