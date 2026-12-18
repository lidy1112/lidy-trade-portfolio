from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

from kis_us_trader import paper
from kis_us_trader import server


KR = paper.StrategyConfig(account_id="test-kr-data", name="test", market="KR")


def setup_function():
    paper.STOP_GUARD_STATE.clear()
    paper.KR_REBOUND_CONFIRMATION_STATE.clear()
    paper.US_SECTOR_STOP_EVENTS.clear()
    paper.US_SECTOR_PAUSE_UNTIL.clear()


def test_data_collection_mode_shortens_waits_and_allows_mixed_market(monkeypatch):
    monkeypatch.setenv("PAPER_DATA_COLLECTION_MODE", "true")
    monkeypatch.setenv("PAPER_DATA_COOLDOWN_MINUTES", "4")
    monkeypatch.setenv("PAPER_DATA_STAGNANT_MIN_HOLD_MINUTES", "3")

    assert paper.reentry_cooldown_minutes() == 4
    assert paper.stagnant_min_hold_minutes() == 3
    assert paper.market_regime_allows_entry(KR, "mixed")


def test_standard_mode_keeps_existing_guardrails(monkeypatch):
    monkeypatch.delenv("PAPER_DATA_COLLECTION_MODE", raising=False)
    monkeypatch.delenv("PAPER_KR_MIXED_HOT_ENABLED", raising=False)

    assert paper.reentry_cooldown_minutes() == paper.REENTRY_COOLDOWN_MINUTES
    assert paper.stagnant_min_hold_minutes() == paper.STAGNANT_MIN_HOLD_MINUTES
    assert not paper.market_regime_allows_entry(KR, "mixed")


def test_korea_stop_reentry_uses_longer_cross_strategy_cooldown(monkeypatch):
    monkeypatch.delenv("PAPER_DATA_COLLECTION_MODE", raising=False)
    monkeypatch.setenv("PAPER_KR_STOP_REENTRY_COOLDOWN_MINUTES", "120")
    strategy = paper.StrategyConfig(account_id="stop-kr", name="trend-protect", market="KR")
    reference = datetime(2026, 7, 24, 10, 0, tzinfo=paper.KST)

    paper.record_stop_loss_guard(strategy, "114800.KS", reference)

    assert paper.stop_reentry_cooldown_minutes(strategy) == 120
    assert paper.entry_blocked_by_stop_guard(strategy, "114800.KS", reference + timedelta(minutes=90))
    assert not paper.entry_blocked_by_stop_guard(
        strategy,
        "114800.KS",
        reference + timedelta(minutes=121),
    )


def test_korea_inverse_rebound_requires_two_stable_observations(monkeypatch):
    monkeypatch.setenv("PAPER_KR_REBOUND_CONFIRMATION_CYCLES", "2")
    monkeypatch.setenv("PAPER_KR_REBOUND_CONFIRMATION_MIN_SECONDS", "15")
    strategy = paper.StrategyConfig(account_id="rebound-kr", name="scalp-fast", market="KR")
    candidate = paper.Candidate(
        "114800.KS",
        "KIWOOM",
        "HOT",
        Decimal("20"),
        Decimal("1100"),
        {"confirmed_5m": True, "momentum_5m": 0.2, "momentum_15m": 0.1},
    )
    context = {"local_regime": "bearish"}
    first = datetime(2026, 7, 24, 10, 0, tzinfo=paper.KST)

    assert not paper.korea_rebound_confirmation_allowed(strategy, candidate, first, context)
    assert not paper.korea_rebound_confirmation_allowed(
        strategy,
        candidate,
        first + timedelta(seconds=10),
        context,
    )
    assert paper.korea_rebound_confirmation_allowed(
        strategy,
        candidate,
        first + timedelta(seconds=20),
        context,
    )


def test_korea_stressed_market_reduces_inverse_position_size(monkeypatch):
    monkeypatch.setenv("PAPER_KR_STRESSED_MARKET_POSITION_MULTIPLIER", "0.25")
    strategy = paper.StrategyConfig(account_id="size-kr", name="scalp-fast", market="KR")
    candidate = paper.Candidate(
        "114800.KS",
        "KIWOOM",
        "HOT",
        Decimal("20"),
        Decimal("1100"),
        {"universe_role": "hedge"},
    )
    context = {
        "updated_at": "2026-07-24T10:00:00+09:00",
        "position_size_multiplier": Decimal("0.75"),
        "local_regime": "bearish",
        "risk_level": "elevated",
    }

    assert paper.position_size_multiplier_for_candidate(strategy, candidate, context) == Decimal("0.25")


def test_performance_mode_allows_only_confirmed_hot_in_mixed_market(monkeypatch):
    monkeypatch.delenv("PAPER_DATA_COLLECTION_MODE", raising=False)
    monkeypatch.setenv("PAPER_KR_MIXED_HOT_ENABLED", "true")
    confirmed_hot = paper.Candidate(
        "005930.KS",
        "KRX",
        "HOT",
        Decimal("20"),
        Decimal("100000"),
        {"confirmed_5m": True},
    )

    assert paper.market_regime_allows_entry(KR, "mixed", confirmed_hot)
    assert not paper.market_regime_allows_entry(
        KR,
        "mixed",
        paper.Candidate("005930.KS", "KRX", "HOT", Decimal("20"), Decimal("100000"), {"confirmed_5m": False}),
    )
    assert not paper.market_regime_allows_entry(
        KR,
        "mixed",
        paper.Candidate("005930.KS", "KRX", "UP", Decimal("20"), Decimal("100000"), {"confirmed_5m": True}),
    )


def test_mixed_market_allows_confirmed_kospi_up_but_not_kosdaq_up(monkeypatch):
    monkeypatch.setenv("PAPER_KR_MIXED_KOSPI_UP_ENABLED", "true")
    monkeypatch.setenv("PAPER_KR_MIXED_HOT_ENABLED", "true")
    context = {"kosdaq_weak": True}

    assert paper.market_regime_allows_entry(
        KR,
        "mixed",
        paper.Candidate("005930.KS", "KRX", "UP", Decimal("20"), Decimal("100000"), {"confirmed_5m": True}),
        context,
    )
    assert not paper.market_regime_allows_entry(
        KR,
        "mixed",
        paper.Candidate("123456.KQ", "KRX", "UP", Decimal("20"), Decimal("100000"), {"confirmed_5m": True}),
        context,
    )


def test_provisional_kospi_up_entry_relaxes_only_closed_bar(monkeypatch):
    monkeypatch.setenv("PAPER_KR_PROVISIONAL_UP_ENABLED", "true")
    candidate = paper.Candidate(
        "005930.KS",
        "KRX",
        "UP",
        Decimal("12"),
        Decimal("100000"),
        {
            "confirmed_5m": False,
            "trend_60m": 0.40,
            "momentum_15m": 0.30,
            "momentum_5m": 0.20,
        },
    )

    assert paper.korea_provisional_up_candidate(candidate, KR)
    assert paper.is_entry_candidate(candidate, KR)
    assert not paper.korea_provisional_up_candidate(
        paper.Candidate("005930.KQ", "KRX", "UP", Decimal("12"), Decimal("100000"), candidate.metrics),
        KR,
    )


def test_mixed_korea_entry_uses_configured_reduced_size(monkeypatch):
    monkeypatch.setenv("PAPER_KR_MIXED_HOT_ENABLED", "true")
    monkeypatch.setenv("PAPER_KR_MIXED_POSITION_MULTIPLIER", "0.40")
    candidate = paper.Candidate("005930.KS", "KRX", "HOT", Decimal("20"), Decimal("100000"), {})

    assert paper.position_size_multiplier_for_candidate(
        KR,
        candidate,
        {"local_regime": "mixed", "position_size_multiplier": 0.75},
    ) == Decimal("0.40")


def test_korea_entry_momentum_ceiling_can_be_relaxed_but_is_capped(monkeypatch):
    monkeypatch.setenv("PAPER_KR_MAX_MOMENTUM_5M", "5.0")
    assert paper.kr_entry_momentum_ceiling() == Decimal("5.0")
    monkeypatch.setenv("PAPER_KR_MAX_MOMENTUM_5M", "20")
    assert paper.kr_entry_momentum_ceiling() == Decimal("6")


def test_korea_index_inverse_shock_forces_bearish_regime(monkeypatch):
    monkeypatch.setenv("PAPER_KR_INDEX_SHOCK_1X_PCT", "2.0")
    inverse = paper.Candidate(
        "114800.KS",
        "KRX",
        "WAIT",
        Decimal("-10"),
        Decimal("104.5"),
        {"prior_close": 100, "opening_ready": True, "momentum_5m": -0.2},
    )
    rising = [
        paper.Candidate(
            f"{index:06d}.KQ",
            "KRX",
            "HOT",
            Decimal("10"),
            Decimal("100"),
            {"momentum_5m": 1, "momentum_15m": 1},
        )
        for index in range(12)
    ]

    assert paper.korea_market_regime([inverse, *rising]) == "bearish"


def test_korea_bearish_inverse_waits_for_confirmed_rebound(monkeypatch):
    monkeypatch.setenv("PAPER_KR_INDEX_SHOCK_1X_PCT", "2.0")
    candidate = paper.Candidate(
        "114800.KS",
        "KRX",
        "WAIT",
        Decimal("-20"),
        Decimal("104"),
        {
            "prior_close": 100,
            "opening_ready": True,
            "momentum_5m": 0.2,
            "momentum_15m": -1.0,
            "confirmed_5m": True,
        },
    )

    assert paper.is_korea_defensive_inverse_candidate(candidate, KR, "bearish")
    candidate.metrics["confirmed_5m"] = False
    assert not paper.is_korea_defensive_inverse_candidate(candidate, KR, "bearish")
    assert not paper.is_korea_defensive_inverse_candidate(candidate, KR, "mixed")


def test_korea_bearish_inverse_uses_reduced_size_and_exclusive_pair(monkeypatch):
    monkeypatch.setenv("PAPER_KR_DEFENSIVE_INVERSE_POSITION_MULTIPLIER", "0.40")
    candidate = paper.Candidate("252670.KS", "KRX", "WAIT", Decimal("-10"), Decimal("109"), {})

    assert paper.position_size_multiplier_for_candidate(
        KR,
        candidate,
        {"local_regime": "bearish", "position_size_multiplier": 0.75},
    ) == Decimal("0.40")
    assert paper.expand_exclusive_symbols({"114800.KS"}) >= {"114800.KS", "252670.KS"}


def test_score_points_marks_defended_low_rebound():
    prices = [100, 99.5, 99, 98, 97, 96, 95, 94, 94, 94.3, 94.8, 95.2, 95.5, 95.8, 96, 96.2, 96.3, 96.5, 96.7, 97]
    metrics = paper.score_points([
        {"price": price, "volume": 100 if index < 19 else 180}
        for index, price in enumerate(prices)
    ])

    assert metrics["signal"] == "REBOUND"
    assert metrics["technical_rebound"] is True
    assert metrics["trend_60m"] < 0
    assert metrics["rebound_pct"] > 0


def test_rebound_candidate_passes_entry_filters_after_confirmation():
    candidate = paper.Candidate(
        "AGPU",
        "NAS",
        "REBOUND",
        Decimal("20"),
        Decimal("97"),
        {
            "technical_rebound": True,
            "trend_60m": -3.0,
            "momentum_15m": 1.04,
            "momentum_5m": 0.83,
            "volume_spike": 1.7,
            "confirmed_5m": True,
        },
    )
    strategy = paper.StrategyConfig(account_id="rebound", name="scalp-fast", market="US")

    assert paper.is_entry_candidate(candidate, strategy)


def test_us_provisional_entry_accepts_high_score_regular_session_signal(monkeypatch):
    monkeypatch.setenv("PAPER_US_PROVISIONAL_ENTRY_ENABLED", "true")
    candidate = paper.Candidate(
        "PALD",
        "NAS",
        "HOT",
        Decimal("38.0"),
        Decimal("11.2"),
        {
            "confirmed_5m": False,
            "regular_session_5m_ready": True,
            "above_session_vwap": True,
            "trend_60m": 4.1,
            "momentum_15m": 3.5,
            "momentum_5m": 1.2,
            "volume_spike": 1.4,
        },
    )
    strategy = paper.StrategyConfig(account_id="us-provisional", name="scalp-fast", market="US")

    assert paper.us_provisional_entry_allowed(candidate, strategy)
    assert paper.is_entry_candidate(candidate, strategy)


def test_us_provisional_entry_still_rejects_weak_signal(monkeypatch):
    monkeypatch.setenv("PAPER_US_PROVISIONAL_ENTRY_ENABLED", "true")
    candidate = paper.Candidate(
        "PALD",
        "NAS",
        "HOT",
        Decimal("23.9"),
        Decimal("11.2"),
        {
            "confirmed_5m": False,
            "regular_session_5m_ready": True,
            "above_session_vwap": True,
            "trend_60m": 4.1,
            "momentum_15m": 3.5,
            "momentum_5m": 1.2,
            "volume_spike": 1.4,
        },
    )
    strategy = paper.StrategyConfig(account_id="us-provisional-weak", name="scalp-fast", market="US")

    assert not paper.us_provisional_entry_allowed(candidate, strategy)
    assert not paper.is_entry_candidate(candidate, strategy)


def test_korea_regime_rotates_out_of_opposite_direction_positions():
    assert paper.korea_regime_position_incompatible("005930.KS", "bearish")
    assert not paper.korea_regime_position_incompatible("114800.KS", "bearish")
    assert paper.korea_regime_position_incompatible("114800.KS", "bullish")
    assert not paper.korea_regime_position_incompatible("005930.KS", "bullish")
    assert not paper.korea_regime_position_incompatible("005930.KS", "mixed")


def test_single_stock_etf_pair_is_classified_and_mutually_exclusive(monkeypatch):
    strategy = paper.StrategyConfig(
        account_id="single-stock-etf",
        name="trend-protect",
        market="US",
        target_fraction=Decimal("0.40"),
    )
    long = paper.Candidate("NVDU", "NAS", "HOT", Decimal("12"), Decimal("100"), {})
    inverse = paper.Candidate("NVDD", "NAS", "HOT", Decimal("12"), Decimal("30"), {})

    assert "NVDU" in paper.LEVERAGED_SYMBOLS
    assert "NVDD" in paper.INVERSE_SYMBOLS
    assert paper.exclusive_candidates([long, inverse]) == [long]
    assert paper.market_direction_allows_entry(strategy, long, {"direction": "bullish"})
    assert not paper.market_direction_allows_entry(strategy, inverse, {"direction": "bullish"})
    assert paper.market_direction_allows_entry(strategy, inverse, {"direction": "bearish"})

    monkeypatch.setenv("PAPER_US_SINGLE_STOCK_ETF_MAX_FRACTION", "0.20")
    assert paper.target_notional_for_symbol("NVDU", Decimal("10000"), strategy) == Decimal("2000.000000")


def test_disabled_collection_mode_ignores_configured_account_list(monkeypatch):
    monkeypatch.setenv("PAPER_DATA_COLLECTION_MODE", "false")
    monkeypatch.setenv("PAPER_DATA_COLLECTION_ACCOUNTS", "paper-scalp,kr-paper-scalp")

    assert paper.configured_collection_account_ids() == set()


def test_data_collection_stop_only_applies_short_cooldown(monkeypatch):
    monkeypatch.setenv("PAPER_DATA_COLLECTION_MODE", "true")
    monkeypatch.setenv("PAPER_DATA_COOLDOWN_MINUTES", "5")
    current = datetime(2026, 7, 15, 13, 45, tzinfo=timezone(timedelta(hours=9)))

    paper.record_stop_loss_guard(KR, "005930.KS", current)
    state = paper.stop_guard_state(KR.account_id)

    assert state["cooldown_until"]["005930.KS"] == current + timedelta(minutes=5)
    assert not state["day_bans"]
    assert state["pause_until"] is None
    assert paper.entry_blocked_by_stop_guard(KR, "005930.KS", current + timedelta(minutes=4))
    assert not paper.entry_blocked_by_stop_guard(KR, "005930.KS", current + timedelta(minutes=5))


def test_data_collection_mode_disables_daily_halts(monkeypatch):
    monkeypatch.setenv("PAPER_DATA_COLLECTION_MODE", "true")
    monkeypatch.delenv("PAPER_DISABLE_HALTS", raising=False)
    monkeypatch.delenv("PAPER_DISABLE_HALTS_DATE", raising=False)

    assert paper.daily_halts_disabled(datetime(2026, 7, 15, tzinfo=timezone.utc))


def test_data_collection_mode_accepts_confirmed_watch_candidate(monkeypatch):
    monkeypatch.setenv("PAPER_DATA_COLLECTION_MODE", "true")
    candidate = paper.Candidate(
        symbol="046210.KQ",
        exchange="KOSDAQ",
        signal="WATCH",
        score=Decimal("7.18"),
        last=Decimal("1430"),
        metrics={
            "trend_60m": 1.132,
            "momentum_15m": 0.281,
            "momentum_5m": 0.492,
            "volume_spike": 1.0,
            "volatility_60m": 0.8,
            "confirmed_5m": True,
        },
    )

    assert paper.is_entry_candidate(candidate, KR)


def test_collection_accounts_are_isolated_from_performance_accounts(monkeypatch):
    collection = paper.StrategyConfig(account_id="kr-paper-scalp", name="scalp-fast", market="KR")
    performance = paper.StrategyConfig(account_id="kr-paper-trend", name="trend-protect", market="KR")
    monkeypatch.setenv("PAPER_DATA_COLLECTION_MODE", "true")
    monkeypatch.setenv("PAPER_DATA_COLLECTION_ACCOUNTS", "paper-scalp,kr-paper-scalp")
    monkeypatch.setenv("PAPER_DATA_COOLDOWN_MINUTES", "5")

    assert paper.paper_data_collection_mode(collection)
    assert not paper.paper_data_collection_mode(performance)
    assert paper.reentry_cooldown_minutes(collection) == 5
    assert paper.reentry_cooldown_minutes(performance) == paper.REENTRY_COOLDOWN_MINUTES
    assert paper.market_regime_allows_entry(collection, "mixed")
    assert not paper.market_regime_allows_entry(performance, "mixed")
    assert paper.daily_halts_disabled(datetime(2026, 7, 15, tzinfo=timezone.utc), collection)
    assert not paper.daily_halts_disabled(datetime(2026, 7, 15, tzinfo=timezone.utc), performance)


def test_performance_account_blocks_up_signal_by_default(monkeypatch):
    performance = paper.StrategyConfig(account_id="kr-paper-trend", name="trend-protect", market="KR")
    monkeypatch.setenv("PAPER_DATA_COLLECTION_MODE", "true")
    monkeypatch.setenv("PAPER_DATA_COLLECTION_ACCOUNTS", "kr-paper-scalp")
    monkeypatch.delenv("PAPER_PERFORMANCE_ALLOW_UP", raising=False)
    candidate = paper.Candidate(
        symbol="005930.KS",
        exchange="KOSPI",
        signal="UP",
        score=Decimal("8.0"),
        last=Decimal("90000"),
        metrics={
            "trend_60m": 1.2,
            "momentum_15m": 0.5,
            "momentum_5m": 0.3,
            "volume_spike": 1.5,
            "volatility_60m": 0.8,
            "confirmed_5m": True,
        },
    )

    assert not paper.is_entry_candidate(candidate, performance)
    monkeypatch.setenv("PAPER_PERFORMANCE_ALLOW_UP", "true")
    assert paper.is_entry_candidate(candidate, performance)


def test_paper_execution_cost_rates_are_market_specific(monkeypatch):
    monkeypatch.setenv("PAPER_KR_COMMISSION_RATE", "0.00015")
    monkeypatch.setenv("PAPER_KR_SLIPPAGE_RATE", "0.0005")
    monkeypatch.setenv("PAPER_KR_SELL_TAX_RATE", "0.0015")
    monkeypatch.setenv("PAPER_KR_FUND_SELL_TAX_RATE", "0")
    monkeypatch.setenv("PAPER_US_COMMISSION_RATE", "0.0007")

    assert paper.paper_commission_rate("005930.KS") == Decimal("0.00015")
    assert paper.paper_commission_rate("AAPL") == Decimal("0.0007")
    assert paper.paper_sell_tax_rate("005930.KS") == Decimal("0.0015")
    assert paper.paper_sell_tax_rate("091160.KS", {"instrument_name": "KODEX 반도체"}) == Decimal("0")
    assert paper.paper_execution_price("005930.KS", Decimal("10000"), "BUY") == Decimal("10005.000000")
    assert paper.paper_execution_price("005930.KS", Decimal("10000"), "SELL") == Decimal("9995.000000")


def test_korea_runs_only_selected_winning_strategy_with_two_times_margin(monkeypatch):
    monkeypatch.delenv("PAPER_KR_ACTIVE_STRATEGIES", raising=False)
    monkeypatch.setenv("PAPER_KR_ACTIVE_STRATEGY", "volume-breakout")
    monkeypatch.setenv("PAPER_KR_MARGIN_ENABLED", "true")
    monkeypatch.setenv("PAPER_KR_GROSS_EXPOSURE", "2.0")

    strategies = paper.selected_kr_strategies()

    assert len(strategies) == 1
    assert strategies[0].name == "volume-breakout"
    assert strategies[0].account_id == "kr-paper-breakout"
    assert strategies[0].target_fraction == Decimal("2")
    assert strategies[0].max_positions == 1
    metrics = paper.strategy_metrics({}, strategies[0])
    assert metrics["financing_preference"] == "credit-or-margin"
    assert metrics["intraday_financing_only"] is True


def test_korea_diversifies_gross_exposure_across_selected_strategies(monkeypatch):
    monkeypatch.setenv(
        "PAPER_KR_ACTIVE_STRATEGIES",
        "scalp-fast,trend-protect,conservative-one,volume-breakout",
    )
    monkeypatch.setenv("PAPER_KR_MARGIN_ENABLED", "true")
    monkeypatch.setenv("PAPER_KR_GROSS_EXPOSURE", "2.0")

    strategies = paper.selected_kr_strategies()

    assert [strategy.name for strategy in strategies] == [
        "scalp-fast",
        "trend-protect",
        "conservative-one",
        "volume-breakout",
    ]
    assert all(strategy.target_fraction == Decimal("2.0") for strategy in strategies)
    assert all(strategy.max_positions == 1 for strategy in strategies)
    allocations = paper.strategy_starting_cash_allocations(strategies, Decimal("10000000"), "KR")
    assert set(allocations.values()) == {Decimal("2500000")}
    assert sum(allocations.values(), Decimal("0")) == Decimal("10000000")


def test_korea_directional_strategy_uses_one_cash_only_sleeve(monkeypatch):
    monkeypatch.setenv("PAPER_KR_ACTIVE_STRATEGIES", "directional-all-in")
    monkeypatch.setenv("PAPER_KR_DIRECTIONAL_PAIR_MODE", "true")
    monkeypatch.setenv("PAPER_KR_MARGIN_ENABLED", "false")

    strategies = paper.selected_kr_strategies()

    assert len(strategies) == 1
    assert strategies[0].name == "directional-all-in"
    assert strategies[0].target_fraction == Decimal("1.00")
    assert strategies[0].max_positions == 1
    assert paper.strategy_starting_cash_allocations(strategies, Decimal("100000000"), "KR") == {
        "kr-paper-directional": Decimal("100000000")
    }


def test_korea_directional_pair_selects_only_confirmed_market_side(monkeypatch):
    monkeypatch.setenv("PAPER_KR_DIRECTIONAL_PAIR_MODE", "true")
    monkeypatch.setenv("PAPER_KR_BLOCK_LEVERAGED_ENTRIES", "true")
    monkeypatch.setenv("PAPER_KR_COMMISSION_RATE", "0")
    monkeypatch.setenv("PAPER_KR_SLIPPAGE_RATE", "0")
    monkeypatch.setenv("PAPER_KR_SELL_TAX_RATE", "0")
    strategy = paper.KR_DIRECTIONAL_STRATEGY
    metrics = {
        "confirmed_5m": True,
        "trend_60m": 1.2,
        "momentum_15m": 0.7,
        "momentum_5m": 0.4,
    }
    leverage = paper.Candidate("122630.KS", "KIWOOM", "HOT", Decimal("10"), Decimal("60000"), dict(metrics))
    plain_inverse = paper.Candidate("114800.KS", "KIWOOM", "HOT", Decimal("10"), Decimal("5000"), dict(metrics))
    inverse = paper.Candidate("252670.KS", "KIWOOM", "HOT", Decimal("10"), Decimal("100"), dict(metrics))
    general_stock = paper.Candidate("005930.KS", "KIWOOM", "HOT", Decimal("10"), Decimal("90000"), dict(metrics))
    context = {"opening_mode": False, "direction": "neutral"}

    assert paper.is_korea_directional_pair_candidate(leverage, strategy, "bullish", context)
    assert not paper.is_korea_directional_pair_candidate(inverse, strategy, "bullish", context)
    assert paper.is_korea_directional_pair_candidate(inverse, strategy, "bearish", context)
    assert paper.is_korea_directional_pair_candidate(plain_inverse, strategy, "bearish", context)
    assert not paper.is_korea_directional_pair_candidate(leverage, strategy, "bearish", context)
    assert not paper.is_korea_directional_pair_candidate(general_stock, strategy, "bullish", context)
    assert not paper.is_korea_directional_pair_candidate(leverage, strategy, "mixed", context)
    assert paper.automatic_instrument_entry_allowed(leverage, strategy)
    assert not paper.automatic_instrument_entry_allowed(general_stock, strategy)
    assert paper.expand_exclusive_symbols({"122630.KS"}) >= {
        "122630.KS",
        "114800.KS",
        "252670.KS",
    }


def test_korea_directional_position_uses_broker_cash_reserve(monkeypatch):
    monkeypatch.setenv("PAPER_KR_DIRECTIONAL_PAIR_MODE", "true")
    strategy = paper.KR_DIRECTIONAL_STRATEGY

    assert paper.cap_korea_directional_notional(
        Decimal("100000000"),
        strategy,
        Decimal("89217146"),
    ) == Decimal("87432803.080000")
    assert paper.cap_korea_directional_notional(Decimal("100000000"), strategy, None) == Decimal("0")
    assert paper.stop_loss_pct_for("252670.KS", strategy) == Decimal("0.008")


def test_korea_directional_position_uses_session_and_flow_limits(monkeypatch):
    monkeypatch.setenv("PAPER_KR_DIRECTIONAL_PAIR_MODE", "true")
    monkeypatch.setenv("PAPER_KR_OPENING_POSITION_MULTIPLIER", "0.35")
    monkeypatch.setenv("PAPER_KR_AFTERNOON_POSITION_MULTIPLIER", "0.35")
    monkeypatch.setenv("PAPER_KR_AFTERNOON_EXCEPTION_POSITION_MULTIPLIER", "0.65")
    strategy = paper.KR_DIRECTIONAL_STRATEGY
    candidate = paper.Candidate(
        "122630.KS",
        "KIWOOM",
        "HOT",
        Decimal("10"),
        Decimal("60000"),
        {
            "confirmed_5m": True,
            "trend_60m": 0.8,
            "momentum_15m": 0.4,
            "momentum_5m": 0.2,
            "above_session_vwap": True,
        },
    )
    opening = {
        "updated_at": "2026-07-23T09:05:00+09:00",
        "position_size_multiplier": 0.75,
        "local_regime": "mixed",
        "direction": "bullish",
        "risk_level": "normal",
        "korea_index": {},
    }
    afternoon = {
        **opening,
        "updated_at": "2026-07-23T13:00:00+09:00",
        "local_regime": "bullish",
        "korea_index": {"kospi_change_pct": 0.9, "kospi_foreign_flow": 1},
    }

    assert paper.position_size_multiplier_for_candidate(strategy, candidate, opening) == Decimal("0.35")
    assert paper.position_size_multiplier_for_candidate(strategy, candidate, afternoon) == Decimal("0.65")


def test_korea_can_enable_up_entries_without_changing_us(monkeypatch):
    monkeypatch.setenv("PAPER_PERFORMANCE_ALLOW_UP", "false")
    monkeypatch.setenv("PAPER_KR_PERFORMANCE_ALLOW_UP", "true")

    kr_strategy = next(strategy for strategy in paper.KR_STRATEGIES if strategy.name == "scalp-fast")
    us_strategy = next(strategy for strategy in paper.STRATEGIES if strategy.name == "scalp-fast")

    assert paper.performance_up_entries_enabled(kr_strategy) is True
    assert paper.performance_up_entries_enabled(us_strategy) is False


def test_performance_selection_quality_blocks_speculative_korea_entries(monkeypatch):
    monkeypatch.setenv("PAPER_KR_SELECTION_QUALITY_ENABLED", "true")
    monkeypatch.setenv("PAPER_KR_BLOCK_KOSDAQ_ENTRIES", "true")
    monkeypatch.setenv("PAPER_KR_BLOCK_LEVERAGED_ENTRIES", "true")
    candidate_metrics = {
        "confirmed_5m": True,
        "trend_60m": 0.8,
        "momentum_15m": 0.3,
        "momentum_5m": 0.2,
    }
    kq = paper.Candidate("123456.KQ", "KIWOOM", "HOT", Decimal("20"), Decimal("10000"), candidate_metrics)
    leveraged = paper.Candidate("0193W0.KS", "KIWOOM", "HOT", Decimal("20"), Decimal("10000"), candidate_metrics)
    assert not paper.is_entry_candidate(kq, KR)
    assert not paper.is_entry_candidate(leveraged, KR)


def test_performance_selection_quality_keeps_confirmed_core_and_rebound(monkeypatch):
    monkeypatch.setenv("PAPER_KR_SELECTION_QUALITY_ENABLED", "true")
    monkeypatch.setenv("PAPER_KR_BLOCK_KOSDAQ_ENTRIES", "true")
    monkeypatch.setenv("PAPER_KR_BLOCK_LEVERAGED_ENTRIES", "true")
    core = paper.Candidate(
        "005930.KS",
        "KIWOOM",
        "HOT",
        Decimal("20"),
        Decimal("100000"),
        {"confirmed_5m": True, "trend_60m": 1.3, "momentum_15m": 0.3, "momentum_5m": 0.2},
    )
    rebound = paper.Candidate(
        "000660.KS",
        "KIWOOM",
        "REBOUND",
        Decimal("20"),
        Decimal("100000"),
        {
            "technical_rebound": True,
            "confirmed_5m": True,
            "trend_60m": -3.0,
            "momentum_15m": 0.4,
            "momentum_5m": 0.2,
            "rebound_pct": 1.3,
        },
    )
    assert paper.is_entry_candidate(core, KR)
    assert paper.is_entry_candidate(rebound, KR)


def test_korea_dynamic_single_stock_leverage_is_blocked_by_name(monkeypatch):
    monkeypatch.setenv("PAPER_KR_BLOCK_LEVERAGED_ENTRIES", "true")
    leveraged = paper.Candidate(
        "0194M0.KS",
        "KIWOOM",
        "HOT",
        Decimal("30"),
        Decimal("12000"),
        {"instrument_name": "KIWOOM 삼성전자선물단일종목레버리지"},
    )
    defensive_inverse = paper.Candidate(
        "252670.KS",
        "KIWOOM",
        "HOT",
        Decimal("30"),
        Decimal("2000"),
        {"instrument_name": "KODEX 200선물인버스2X"},
    )

    assert paper.korean_leveraged_instrument(leveraged)
    assert not paper.automatic_instrument_entry_allowed(leveraged, KR)
    assert paper.automatic_instrument_entry_allowed(defensive_inverse, KR)


def test_korea_expected_edge_must_cover_costs_and_net_buffer(monkeypatch):
    monkeypatch.setenv("PAPER_KR_COMMISSION_RATE", "0.0035")
    monkeypatch.setenv("PAPER_KR_SLIPPAGE_RATE", "0.0005")
    monkeypatch.setenv("PAPER_KR_SELL_TAX_RATE", "0.002")
    monkeypatch.setenv("PAPER_KR_MIN_EXPECTED_EDGE_PCT", "1.00")
    monkeypatch.setenv("PAPER_KR_MIN_NET_EDGE_PCT", "0.20")
    weak = paper.Candidate(
        "005930.KS",
        "KIWOOM",
        "HOT",
        Decimal("20"),
        Decimal("100000"),
        {"trend_60m": 1.1, "momentum_15m": 0.3, "momentum_5m": 0.2},
    )
    strong = paper.Candidate(
        "000660.KS",
        "KIWOOM",
        "HOT",
        Decimal("20"),
        Decimal("300000"),
        {"trend_60m": 1.3, "momentum_15m": 0.3, "momentum_5m": 0.2},
    )

    assert not paper.korea_expected_edge_allowed(weak, KR)
    assert paper.korea_expected_edge_allowed(strong, KR)


def test_korea_take_profit_has_cost_aware_floor(monkeypatch):
    monkeypatch.setenv("PAPER_KR_COMMISSION_RATE", "0.0035")
    monkeypatch.setenv("PAPER_KR_SLIPPAGE_RATE", "0.0005")
    monkeypatch.setenv("PAPER_KR_SELL_TAX_RATE", "0.002")
    monkeypatch.setenv("PAPER_KR_MIN_GROSS_TAKE_PROFIT_PCT", "0.012")
    strategy = next(item for item in paper.KR_STRATEGIES if item.name == "scalp-fast")
    position = {"symbol": "005930.KS", "strategy_snapshot": {"instrument_type": "equity"}}

    assert paper.effective_take_profit_pct(position, strategy) == Decimal("0.012")


def test_us_entry_requires_matching_market_direction():
    strategy = paper.StrategyConfig(account_id="test-us", name="test", market="US")
    long_candidate = paper.Candidate("AAPL", "NAS", "HOT", Decimal("9"), Decimal("200"), {})
    weak_long_candidate = paper.Candidate(
        "MSFT", "NAS", "HOT", Decimal("9"), Decimal("500"), {"above_session_vwap": False}
    )
    inverse_candidate = paper.Candidate("SQQQ", "NAS", "HOT", Decimal("9"), Decimal("30"), {})
    bearish_context = {
        "direction": "bearish",
        "qqq_bearish": True,
        "qqq_above_session_vwap": False,
    }

    assert paper.market_direction_allows_entry(strategy, long_candidate, {"direction": "bullish"})
    assert not paper.market_direction_allows_entry(strategy, weak_long_candidate, {"direction": "bullish"})
    assert not paper.market_direction_allows_entry(strategy, inverse_candidate, {"direction": "bullish"})
    assert paper.market_direction_allows_entry(strategy, inverse_candidate, bearish_context)
    assert not paper.market_direction_allows_entry(
        strategy,
        inverse_candidate,
        {**bearish_context, "qqq_above_session_vwap": True},
    )
    assert not paper.market_direction_allows_entry(strategy, long_candidate, {"direction": "bearish"})
    assert not paper.market_direction_allows_entry(strategy, long_candidate, {"direction": "neutral"})


def test_us_soxs_requires_bearish_technology_and_both_under_vwap():
    strategy = paper.StrategyConfig(account_id="test-us", name="test", market="US")
    candidate = paper.Candidate("SOXS", "AMS", "HOT", Decimal("9"), Decimal("12"), {})
    context = {
        "direction": "bearish",
        "technology_regime": "bearish",
        "qqq_above_session_vwap": False,
        "soxl_above_session_vwap": False,
    }

    assert paper.market_direction_allows_entry(strategy, candidate, context)
    assert not paper.market_direction_allows_entry(
        strategy,
        candidate,
        {**context, "soxl_above_session_vwap": True},
    )


def test_aggressive_inverse_accepts_up_before_confirmation_and_restores_size(monkeypatch):
    monkeypatch.setenv("PAPER_US_AGGRESSIVE_INVERSE_ENABLED", "true")
    monkeypatch.setenv("PAPER_US_AGGRESSIVE_INVERSE_MAX_MOMENTUM_5M", "3.0")
    monkeypatch.setenv("PAPER_US_AGGRESSIVE_INVERSE_POSITION_MULTIPLIER", "0.90")
    strategy = paper.StrategyConfig(account_id="test-us", name="scalp-fast", market="US")
    candidate = paper.Candidate(
        "SQQQ",
        "NAS",
        "UP",
        Decimal("12"),
        Decimal("30"),
        {
            "trend_60m": 1.12,
            "momentum_15m": 1.14,
            "momentum_5m": 0.68,
            "regular_session_5m_ready": True,
            "confirmed_5m": False,
        },
    )
    context = {
        "direction": "bearish",
        "qqq_bearish": True,
        "qqq_above_session_vwap": False,
        "position_size_multiplier": 0.75,
    }

    assert paper.is_us_aggressive_inverse_candidate(candidate, strategy, context)
    assert paper.position_size_multiplier_for_candidate(strategy, candidate, context) == Decimal("0.90")
    monkeypatch.setenv("PAPER_US_AGGRESSIVE_INVERSE_ENABLED", "false")
    assert not paper.is_us_aggressive_inverse_candidate(candidate, strategy, context)
    assert paper.position_size_multiplier_for_candidate(strategy, candidate, context) == Decimal("0.75")


def test_aggressive_recovery_restores_long_size_unless_risk_is_high(monkeypatch):
    monkeypatch.setenv("PAPER_US_AGGRESSIVE_RECOVERY_POSITION_MULTIPLIER", "0.90")
    strategy = paper.StrategyConfig(account_id="test-us", name="scalp-fast", market="US")
    candidate = paper.Candidate("AAPL", "NAS", "HOT", Decimal("12"), Decimal("200"), {})
    context = {
        "direction": "bullish",
        "technology_recovery": True,
        "risk_level": "elevated",
        "position_size_multiplier": 0.75,
    }

    assert paper.position_size_multiplier_for_candidate(strategy, candidate, context) == Decimal("0.90")
    assert paper.position_size_multiplier_for_candidate(
        strategy,
        candidate,
        {**context, "risk_level": "high"},
    ) == Decimal("0.75")


def test_two_us_sector_stops_pause_that_sector_for_all_strategies(monkeypatch):
    monkeypatch.setenv("PAPER_US_SECTOR_STOP_WINDOW_MINUTES", "30")
    monkeypatch.setenv("PAPER_US_SECTOR_PAUSE_MINUTES", "60")
    first = paper.StrategyConfig(account_id="test-us-a", name="scalp-fast", market="US")
    second = paper.StrategyConfig(account_id="test-us-b", name="trend-protect", market="US")
    current = datetime(2026, 7, 16, 10, 15, tzinfo=paper.ET)

    paper.record_stop_loss_guard(first, "NVDA", current, {"sector": "Technology", "industry": "Semiconductors"})
    paper.record_stop_loss_guard(
        second,
        "AMD",
        current + timedelta(minutes=10),
        {"sector": "Technology", "industry": "Semiconductors"},
    )

    assert paper.entry_blocked_by_stop_guard(
        first,
        "AVGO",
        current + timedelta(minutes=11),
        {"sector": "Technology", "industry": "Semiconductors"},
    )
    assert not paper.entry_blocked_by_stop_guard(
        first,
        "JNJ",
        current + timedelta(minutes=11),
        {"sector": "Health Care", "industry": "Drug Manufacturers"},
    )
    assert not paper.entry_blocked_by_stop_guard(
        first,
        "AVGO",
        current + timedelta(minutes=70),
        {"sector": "Technology", "industry": "Semiconductors"},
    )


def test_stop_cluster_pause_survives_engine_restart_from_trade_times():
    current = datetime(2026, 7, 17, 23, 52, tzinfo=paper.KST)
    events = [current - timedelta(minutes=15), current - timedelta(minutes=4)]

    assert paper.stop_cluster_pause_until(events, current) == current + timedelta(minutes=26)
    assert paper.stop_cluster_pause_until(events[:1], current) is None
    assert paper.stop_cluster_pause_until(events, current + timedelta(minutes=27)) is None


def test_us_strategies_use_earlier_stop_profit_and_trailing_thresholds():
    strategies = {strategy.name: strategy for strategy in paper.STRATEGIES}

    assert strategies["scalp-fast"].stop_loss_pct == Decimal("0.008")
    assert strategies["scalp-fast"].take_profit_pct == Decimal("0.008")
    assert strategies["scalp-fast"].protect_trigger_pct == Decimal("0.004")
    assert strategies["scalp-fast"].trailing_stop_pct == Decimal("0.0035")
    assert strategies["trend-protect"].stop_loss_pct == Decimal("0.010")
    assert strategies["trend-protect"].take_profit_pct == Decimal("0.012")
    assert strategies["trend-protect"].target_fraction == Decimal("0.12")
    assert strategies["trend-protect"].min_trend_60m == Decimal("0.50")
    assert strategies["conservative-one"].stop_loss_pct == Decimal("0.008")
    assert strategies["conservative-one"].take_profit_pct == Decimal("0.008")
    assert strategies["volume-breakout"].stop_loss_pct == Decimal("0.010")
    assert strategies["volume-breakout"].take_profit_pct == Decimal("0.008")


def test_strategy_halts_are_bypassed_through_configured_market_date(monkeypatch):
    monkeypatch.setenv("PAPER_DISABLE_STRATEGY_HALTS_UNTIL", "2026-07-23")
    strategy = paper.StrategyConfig(account_id="test-us", name="scalp-fast", market="US")
    first = datetime(2026, 7, 23, 10, 0, tzinfo=paper.ET)

    paper.record_stop_loss_guard(strategy, "AAPL", first)
    paper.record_stop_loss_guard(strategy, "MSFT", first + timedelta(minutes=5))

    assert paper.automatic_strategy_halts_disabled(first, strategy)
    assert not paper.entry_blocked_by_stop_guard(strategy, "NVDA", first + timedelta(minutes=6))
    assert paper.entry_blocked_by_stop_guard(strategy, "AAPL", first + timedelta(minutes=6))
    after_cutoff = first + timedelta(days=1)
    paper.stop_guard_state(strategy.account_id)["pause_until"] = after_cutoff + timedelta(minutes=30)
    assert not paper.automatic_strategy_halts_disabled(after_cutoff, strategy)
    assert paper.entry_blocked_by_stop_guard(strategy, "NVDA", after_cutoff)


def test_strategy_daily_halt_includes_unrealized_loss(monkeypatch):
    monkeypatch.delenv("PAPER_DISABLE_STRATEGY_HALTS_UNTIL", raising=False)
    monkeypatch.setenv("PAPER_DISABLE_HALTS", "false")

    class Store:
        def daily_start_equity(self, _reference, _market):
            return Decimal("25000000")

        def account(self):
            return {"cash": Decimal("5000000")}

    strategy = next(item for item in paper.KR_STRATEGIES if item.name == "trend-protect")
    reference = datetime(2026, 7, 22, 13, 0, tzinfo=paper.KST)
    positions = [{"symbol": "005930.KS", "qty": Decimal("200"), "avg_entry": Decimal("100000")}]

    assert paper.strategy_equity_loss_halt(
        Store(),
        strategy,
        reference,
        positions,
        {"005930.KS": Decimal("97000")},
    )
    assert not paper.strategy_equity_loss_halt(
        Store(),
        strategy,
        reference,
        positions,
        {"005930.KS": Decimal("99500")},
    )


def test_partial_profit_quantity_sells_half_and_handles_one_korean_share(monkeypatch):
    monkeypatch.setenv("PAPER_PARTIAL_TAKE_PROFIT_FRACTION", "0.5")
    monkeypatch.delenv("PAPER_US_INTEGER_QUANTITY", raising=False)

    assert paper.partial_take_profit_quantity("AAPL", Decimal("12.431443")) == Decimal("6.21572150")
    assert paper.partial_take_profit_quantity("005930.KS", Decimal("5")) == Decimal("2")
    assert paper.partial_take_profit_quantity("005930.KS", Decimal("1")) == Decimal("1")


def test_partial_profit_quantity_uses_whole_shares_for_kiwoom_us_mock(monkeypatch):
    monkeypatch.setenv("PAPER_PARTIAL_TAKE_PROFIT_FRACTION", "0.5")
    monkeypatch.setenv("PAPER_US_INTEGER_QUANTITY", "true")

    assert paper.paper_quantity_step("AAPL") == Decimal("1")
    assert paper.partial_take_profit_quantity("AAPL", Decimal("13")) == Decimal("6")


def test_continuation_add_requires_confirmed_rise_beyond_partial_profit(monkeypatch):
    monkeypatch.setenv("PAPER_CONTINUATION_ADD_TRIGGER_PCT", "0.004")
    monkeypatch.setenv("PAPER_CONTINUATION_NEAR_HIGH_PCT", "0.0015")
    position = {
        "highest_price": 101.25,
        "strategy_snapshot": {
            "partial_profit_taken": True,
            "partial_profit_price": 100.8,
            "continuation_add_done": False,
        },
    }
    candidate = paper.Candidate(
        "AAPL",
        "NAS",
        "HOT",
        Decimal("10"),
        Decimal("101.25"),
        {
            "confirmed_5m": True,
            "trend_60m": 1.2,
            "momentum_15m": 0.5,
            "momentum_5m": 0.2,
            "above_session_vwap": True,
        },
    )

    assert paper.continuation_add_allowed(position, candidate, Decimal("101.25"))
    assert not paper.continuation_add_allowed(position, candidate, Decimal("101.10"))
    assert not paper.continuation_add_allowed(
        {**position, "strategy_snapshot": {**position["strategy_snapshot"], "continuation_add_done": True}},
        candidate,
        Decimal("101.25"),
    )


def test_korea_opening_entries_use_half_position_by_default(monkeypatch):
    monkeypatch.delenv("PAPER_KR_OPENING_POSITION_MULTIPLIER", raising=False)
    us = paper.StrategyConfig(account_id="test-us", name="test", market="US")

    assert paper.opening_position_multiplier(KR, True) == Decimal("0.5")
    assert paper.opening_position_multiplier(KR, False) == Decimal("1")
    assert paper.opening_position_multiplier(us, True) == Decimal("1")


def test_protected_stop_quote_locks_profit_after_exit_costs(monkeypatch):
    monkeypatch.setenv("PAPER_US_COMMISSION_RATE", "0.0007")
    monkeypatch.setenv("PAPER_US_SLIPPAGE_RATE", "0.0005")
    monkeypatch.setenv("PAPER_US_SELL_TAX_RATE", "0")
    monkeypatch.setenv("PAPER_PROTECT_NET_BUFFER_PCT", "0.001")
    monkeypatch.setenv("PAPER_US_PROTECT_EXECUTION_BUFFER_PCT", "0.003")
    strategy = paper.StrategyConfig(account_id="test", name="trend-protect", market="US")
    position = {"symbol": "AAPL", "avg_entry": 100, "strategy_snapshot": {}}

    quote = paper.protected_stop_quote(position, strategy)
    net_per_share = quote * (Decimal("1") - Decimal("0.0005") - Decimal("0.003")) * (Decimal("1") - Decimal("0.0007"))

    assert paper.protect_net_lock_pct(strategy) == Decimal("0.001")
    assert net_per_share.quantize(Decimal("0.000001")) == Decimal("100.100000")


def test_us_trend_entry_requires_vwap_and_multi_timeframe_confirmation(monkeypatch):
    monkeypatch.setenv("PAPER_US_SELECTION_QUALITY_ENABLED", "true")
    monkeypatch.setenv("PAPER_US_SELECTION_MIN_SCORE", "16")
    candidate = paper.Candidate(
        "AAPL",
        "NAS",
        "HOT",
        Decimal("20"),
        Decimal("200"),
        {
            "confirmed_5m": True,
            "above_session_vwap": False,
            "trend_60m": 0.8,
            "momentum_15m": 0.3,
            "momentum_5m": 0.1,
            "volume_spike": 1.0,
            "volatility_60m": 1.0,
        },
    )
    strategy = next(item for item in paper.STRATEGIES if item.name == "trend-protect")

    assert not paper.is_entry_candidate(candidate, strategy)
    candidate.metrics["above_session_vwap"] = True
    assert paper.is_entry_candidate(candidate, strategy)


def test_korean_profit_protect_waits_and_arms_above_round_trip_cost(monkeypatch):
    monkeypatch.setenv("PAPER_KR_COMMISSION_RATE", "0.0035")
    monkeypatch.setenv("PAPER_KR_SLIPPAGE_RATE", "0.0005")
    monkeypatch.setenv("PAPER_KR_SELL_TAX_RATE", "0.002")
    monkeypatch.setenv("PAPER_PROTECT_NET_BUFFER_PCT", "0.002")
    monkeypatch.setenv("PAPER_KR_PROTECT_MIN_HOLD_MINUTES", "3")
    monkeypatch.setenv("PAPER_KR_PROTECT_ARM_BUFFER_PCT", "0.003")
    strategy = paper.StrategyConfig(
        account_id="kr-test",
        name="conservative-one",
        market="KR",
        protect_trigger_pct=Decimal("0.0035"),
        protect_lock_pct=Decimal("0.002"),
    )
    current = datetime(2026, 7, 22, 11, 56, tzinfo=paper.KST)
    position = {
        "symbol": "012690.KS",
        "avg_entry": 100,
        "opened_at": (current - timedelta(minutes=1)).isoformat(),
        "strategy_snapshot": {"instrument_name": "모나리자", "instrument_type": "equity"},
    }
    stop = paper.protected_stop_quote(position, strategy)
    trigger = paper.effective_protect_trigger_pct(position, strategy)

    assert trigger is not None
    assert trigger > Decimal("0.01")
    assert not paper.profit_protect_triggered(
        position,
        strategy,
        stop,
        trigger + Decimal("0.001"),
        reference=current,
    )

    position["opened_at"] = (current - timedelta(minutes=4)).isoformat()
    assert paper.profit_protect_triggered(
        position,
        strategy,
        stop,
        trigger + Decimal("0.001"),
        reference=current,
    )


def test_paper_universe_is_strictly_filtered_by_market():
    mixed = ["005930.KS:KOSPI", "340360.KQ:KOSDAQ", "AAPL:NAS", "SOXL:AMS"]

    assert paper.filter_symbols_for_market(mixed, "KR") == ["005930.KS:KOSPI", "340360.KQ:KOSDAQ"]
    assert paper.filter_symbols_for_market(mixed, "US") == ["AAPL:NAS", "SOXL:AMS"]


def test_manual_close_is_marked_exempt_from_trading_restrictions(monkeypatch):
    sold = {}

    class Store:
        def __init__(self, _database_url, _account_id):
            pass

        def ensure_schema(self):
            pass

        def open_positions(self):
            return [{
                "symbol": "AAPL",
                "qty": 2,
                "avg_entry": 100,
                "strategy_snapshot": {"exchange": "NY", "entry_marker": "preserved"},
            }]

        def sell(self, position, price, qty, reason, metrics, **kwargs):
            sold.update(position=position, price=price, qty=qty, reason=reason, metrics=metrics, kwargs=kwargs)

        def close(self):
            pass

    class Sink:
        def __init__(self, _database_url):
            pass

        def latest_ticks(self, _symbols):
            return [{"symbol": "AAPL", "price": 95, "time": "now", "session": "regular"}]

        def close(self):
            pass

    monkeypatch.setattr(server, "PaperStore", Store)
    monkeypatch.setattr(server, "PostgresSink", Sink)

    result = server.close_paper_position(
        SimpleNamespace(database_url="postgresql://test"),
        {"account_id": "paper-scalp", "symbol": "AAPL"},
    )

    assert result["status"] == "closed"
    assert sold["reason"] == "manual-close"
    assert sold["qty"] == Decimal("2")
    assert sold["metrics"]["exchange"] == "NY"
    assert sold["metrics"]["entry_marker"] == "preserved"
    assert sold["kwargs"] == {"restriction_exempt": True}


def test_manual_close_waits_for_broker_fill_before_resuming_engines(monkeypatch):
    events = []

    class Store:
        def __init__(self, _database_url, _account_id):
            self.conn = object()

        def account(self):
            return {"market": "US"}

        def open_positions(self):
            return [{
                "symbol": "VST",
                "qty": 56,
                "avg_entry": 166.70,
                "strategy_snapshot": {"exchange": "NY"},
            }]

        def sell(self, _position, _price, _qty, _reason, _metrics, **_kwargs):
            events.append("sell")

        def close(self):
            events.append("close-store")

    class Sink:
        def __init__(self, _database_url):
            pass

        def latest_ticks(self, _symbols):
            return [{"symbol": "VST", "price": 166.20, "time": "now", "session": "regular"}]

        def close(self):
            pass

    monkeypatch.setattr(server, "PaperStore", Store)
    monkeypatch.setattr(server, "PostgresSink", Sink)
    monkeypatch.setattr(
        server,
        "pause_paper_engines",
        lambda _url, market: events.append(f"pause-{market}") or {"paper-conservative": True},
    )
    monkeypatch.setattr(
        server,
        "resume_paper_engines",
        lambda _url, previous: events.append(f"resume-{bool(previous)}"),
    )
    monkeypatch.setattr(server, "_latest_paper_trade_id", lambda *_args: 321)

    def confirmed_fill(_url, market, paper_trade_id):
        events.append(f"wait-{market}-{paper_trade_id}")
        return {"status": "FILLED", "order_no": "000123", "error": None}

    monkeypatch.setattr(server, "_wait_manual_order", confirmed_fill)

    result = server.close_paper_position(
        SimpleNamespace(database_url="postgresql://test"),
        {"account_id": "paper-conservative", "symbol": "VST"},
    )

    assert result["status"] == "filled"
    assert result["order_no"] == "000123"
    assert result["paper_trade_id"] == 321
    assert events.index("pause-US") < events.index("sell") < events.index("wait-US-321")
    assert events.index("wait-US-321") < events.index("resume-True")


def test_restriction_queries_exclude_exempt_manual_trades():
    class Cursor:
        def __init__(self):
            self.queries = []

        def execute(self, query, _params):
            self.queries.append(" ".join(query.split()))

        def fetchall(self):
            return []

        def fetchone(self):
            return (0, 10000)

        def close(self):
            pass

    class Connection:
        def __init__(self):
            self.cursors = []

        def cursor(self):
            cursor = Cursor()
            self.cursors.append(cursor)
            return cursor

    store = object.__new__(paper.PaperStore)
    store.account_id = "paper-scalp"
    store.conn = Connection()
    reference = paper.now()

    store.recently_exited_market_symbols("US")
    store.daily_realized_pnl(reference, "US")
    store.market_daily_loss_halt(reference, "US")

    queries = [query for cursor in store.conn.cursors for query in cursor.queries]
    assert all("restriction_exempt" in query for query in queries)
