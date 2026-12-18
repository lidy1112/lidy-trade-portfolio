from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from kis_us_trader.paper import (
    Candidate,
    StrategyConfig,
    completed_five_minute_confirmation,
    dart_blocks_entry,
    dart_position_size_multiplier,
    dart_signal_for_symbol,
    effective_market_context,
    is_korea_opening_entry_candidate,
    korea_opening_metrics,
    korea_opening_window,
    manual_exit_lock_active,
    paper_liquidation_required,
    paper_snapshot_allowed,
    paper_trading_allowed,
    hard_stop_triggered,
    partial_take_profit_quantity,
    position_stop_loss_pct,
    us_overnight_hold_enabled,
    us_regular_session_metrics,
)
from kis_us_trader import server


ET = ZoneInfo("America/New_York")
US = StrategyConfig(account_id="test-us", name="test", market="US")
KR = StrategyConfig(account_id="test-kr", name="test", market="KR")


def test_us_orders_only_during_regular_session():
    assert not paper_trading_allowed(datetime(2026, 7, 13, 9, 29, tzinfo=ET), US)
    assert paper_trading_allowed(datetime(2026, 7, 13, 9, 30, tzinfo=ET), US)
    assert paper_trading_allowed(datetime(2026, 7, 13, 15, 49, tzinfo=ET), US)
    assert not paper_trading_allowed(datetime(2026, 7, 13, 15, 50, tzinfo=ET), US)


def test_us_positions_are_liquidated_in_final_ten_minutes():
    assert not paper_liquidation_required(datetime(2026, 7, 13, 15, 49, tzinfo=ET), US)
    assert paper_liquidation_required(datetime(2026, 7, 13, 15, 50, tzinfo=ET), US)
    assert not paper_liquidation_required(datetime(2026, 7, 13, 16, 0, tzinfo=ET), US)


def test_only_configured_us_symbols_can_be_held_overnight(monkeypatch):
    monkeypatch.setenv("PAPER_US_OVERNIGHT_SYMBOLS", "TSLA")
    assert us_overnight_hold_enabled("TSLA", US)
    assert not us_overnight_hold_enabled("NVDA", US)
    assert not us_overnight_hold_enabled("TSLA", KR)


def test_configured_overnight_symbol_is_exempt_from_hard_stop(monkeypatch):
    monkeypatch.setenv("PAPER_US_OVERNIGHT_SYMBOLS", "TSLA")
    position = {"symbol": "TSLA", "avg_entry": "100", "strategy_snapshot": {}}
    assert not hard_stop_triggered(position, Decimal("1"), US)
    other = {"symbol": "NVDA", "avg_entry": "100", "strategy_snapshot": {}}
    assert hard_stop_triggered(other, Decimal("98"), US)


def test_tsla_partial_profit_is_small(monkeypatch):
    monkeypatch.setenv("PAPER_US_TSLA_PARTIAL_TAKE_PROFIT_FRACTION", "0.10")
    monkeypatch.setenv("PAPER_US_INTEGER_QUANTITY", "true")
    assert partial_take_profit_quantity("TSLA", Decimal("65")) == Decimal("6")


def test_return_snapshots_cover_trading_and_liquidation_window_only():
    assert not paper_snapshot_allowed(datetime(2026, 7, 13, 9, 29, tzinfo=ET), US)
    assert paper_snapshot_allowed(datetime(2026, 7, 13, 9, 30, tzinfo=ET), US)
    assert paper_snapshot_allowed(datetime(2026, 7, 13, 15, 55, tzinfo=ET), US)
    assert not paper_snapshot_allowed(datetime(2026, 7, 13, 16, 0, tzinfo=ET), US)


def test_return_graph_filters_existing_off_session_points():
    points = [
        {"time": datetime(2026, 7, 13, hour, minute, tzinfo=ET).isoformat(), "equity": value, "pnl": value - 100}
        for hour, minute, value in [(9, 29, 99), (9, 30, 100), (15, 59, 101), (16, 0, 102)]
    ]

    filtered = server.compact_return_points(points, "minute", "US")

    assert [point["equity"] for point in filtered] == [100, 101]
    assert "America/New_York" in server.return_snapshot_session_sql("s", "US")


def test_us_weekend_is_closed():
    assert not paper_trading_allowed(datetime(2026, 7, 11, 10, 0, tzinfo=ET), US)


def test_korea_orders_start_at_the_open():
    kst = ZoneInfo("Asia/Seoul")
    assert not paper_trading_allowed(datetime(2026, 7, 14, 8, 59, tzinfo=kst), KR)
    assert paper_trading_allowed(datetime(2026, 7, 14, 9, 0, tzinfo=kst), KR)


def test_manual_position_has_short_exit_handoff_window(monkeypatch):
    kst = ZoneInfo("Asia/Seoul")
    monkeypatch.setenv("PAPER_MANUAL_POSITION_MIN_HOLD_MINUTES", "15")
    position = {
        "opened_at": datetime(2026, 7, 14, 10, 0, tzinfo=kst).isoformat(),
        "strategy_snapshot": {"manual": True},
    }

    assert manual_exit_lock_active(position, datetime(2026, 7, 14, 10, 14, tzinfo=kst))
    assert not manual_exit_lock_active(position, datetime(2026, 7, 14, 10, 15, tzinfo=kst))
    position["strategy_snapshot"]["manual_requested_at"] = datetime(
        2026, 7, 14, 10, 10, tzinfo=kst
    ).isoformat()
    assert manual_exit_lock_active(position, datetime(2026, 7, 14, 10, 24, tzinfo=kst))
    assert not manual_exit_lock_active(position, datetime(2026, 7, 14, 10, 25, tzinfo=kst))
    position["strategy_snapshot"]["manual_min_hold_minutes"] = 1
    assert manual_exit_lock_active(position, datetime(2026, 7, 14, 10, 10, 30, tzinfo=kst))
    assert not manual_exit_lock_active(position, datetime(2026, 7, 14, 10, 11, tzinfo=kst))
    position["strategy_snapshot"] = {}
    assert not manual_exit_lock_active(position, datetime(2026, 7, 14, 10, 1, tzinfo=kst))


def test_manual_ultra_scalp_uses_position_stop_override():
    position = {
        "symbol": "0197X0.KS",
        "avg_entry": "10000",
        "strategy_snapshot": {"manual_stop_loss_pct": "0.008"},
    }

    assert position_stop_loss_pct(position, KR) == Decimal("0.008")


def test_korea_opening_window_is_limited_to_first_ten_minutes():
    kst = ZoneInfo("Asia/Seoul")
    assert korea_opening_window(datetime(2026, 7, 14, 9, 0, tzinfo=kst))
    assert korea_opening_window(datetime(2026, 7, 14, 9, 9, tzinfo=kst))
    assert not korea_opening_window(datetime(2026, 7, 14, 9, 10, tzinfo=kst))


def test_korea_opening_direction_override_is_date_scoped(monkeypatch):
    from kis_us_trader import paper

    kst = ZoneInfo("Asia/Seoul")
    monkeypatch.setenv("PAPER_KR_OPENING_DIRECTION_OVERRIDE", "bullish")
    monkeypatch.setenv("PAPER_KR_OPENING_DIRECTION_OVERRIDE_DATE", "2026-07-23")

    assert paper.korea_opening_direction_override(datetime(2026, 7, 23, 9, 1, tzinfo=kst)) == "bullish"
    assert paper.korea_opening_direction_override(datetime(2026, 7, 24, 9, 1, tzinfo=kst)) is None


def test_korea_session_sizing_reduces_open_and_afternoon(monkeypatch):
    from kis_us_trader import paper

    kst = ZoneInfo("Asia/Seoul")
    monkeypatch.setenv("PAPER_KR_OPENING_POSITION_MULTIPLIER", "0.35")
    monkeypatch.setenv("PAPER_KR_CONFIRMED_POSITION_MULTIPLIER", "0.75")
    monkeypatch.setenv("PAPER_KR_AFTERNOON_POSITION_MULTIPLIER", "0.35")
    monkeypatch.setenv("PAPER_KR_AFTERNOON_EXCEPTION_POSITION_MULTIPLIER", "0.65")

    assert paper.korea_session_position_multiplier(datetime(2026, 7, 23, 9, 5, tzinfo=kst)) == Decimal("0.35")
    assert paper.korea_session_position_multiplier(datetime(2026, 7, 23, 10, 0, tzinfo=kst)) == Decimal("0.75")
    assert paper.korea_session_position_multiplier(datetime(2026, 7, 23, 13, 0, tzinfo=kst)) == Decimal("0.35")
    assert paper.korea_session_position_multiplier(
        datetime(2026, 7, 23, 13, 0, tzinfo=kst),
        high_conviction=True,
    ) == Decimal("0.65")


def test_korea_opening_metrics_require_a_fresh_local_print():
    kst = ZoneInfo("Asia/Seoul")
    reference = datetime(2026, 7, 14, 9, 1, tzinfo=kst)
    points = [
        {"time": "2026-07-13T15:29:00+09:00", "price": 100},
        {"time": "2026-07-14T09:00:00+09:00", "price": 101},
        {"time": "2026-07-14T09:01:00+09:00", "price": 101.2},
    ]

    metrics = korea_opening_metrics(points, reference)

    assert metrics["opening_ready"]
    assert metrics["opening_gap_pct"] == 1.0
    assert metrics["opening_move_pct"] > 0


def test_korea_opening_uses_us_news_direction_after_local_tick(monkeypatch):
    from kis_us_trader import paper

    kst = ZoneInfo("Asia/Seoul")
    reference = datetime(2026, 7, 14, 9, 1, tzinfo=kst)
    monkeypatch.setattr(
        paper,
        "read_market_intelligence",
        lambda: {
            "strategy": {
                "direction": "bullish",
                "risk_level": "elevated",
                "position_size_multiplier": 0.75,
                "sentiment_score": 3,
                "summary": "전일 미국장 상승 · 뉴스 긍정",
            }
        },
    )
    context = effective_market_context([], "KR", reference)
    candidate = Candidate(
        symbol="005930.KS",
        exchange="YAHOO",
        signal="DATA",
        score=Decimal("-999"),
        last=Decimal("101.2"),
        metrics={"opening_ready": True, "opening_gap_pct": 1.0, "opening_move_pct": 0.2},
    )

    assert context["opening_mode"]
    assert context["direction"] == "bullish"
    assert context["position_size_multiplier"] == 0.75
    assert is_korea_opening_entry_candidate(candidate, KR, context, reference)


def test_korea_market_context_uses_dart_strategy_and_blocks_matching_symbol(monkeypatch):
    from kis_us_trader import paper

    reference = datetime(2026, 7, 14, 10, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    monkeypatch.setattr(
        paper,
        "read_market_intelligence",
        lambda: {
            "strategy": {"direction": "bullish", "summary": "미국 전략"},
            "korea_strategy": {
                "direction": "bullish",
                "risk_level": "normal",
                "position_size_multiplier": 1,
                "summary": "OpenDART 고위험 1종목 진입차단",
                "dart_filing_count": 3,
                "dart_high_risk_count": 1,
                "dart_blocked_codes": ["005930"],
                "dart_caution_codes": ["000660"],
                "dart_signal_by_code": {
                    "005930": {"risk": "high", "sentiment": -2, "title": "유상증자결정"},
                    "000660": {"risk": "elevated", "sentiment": -1, "title": "최대주주변경"},
                },
            },
        },
    )

    context = effective_market_context([], "KR", reference)

    assert context["dart_high_risk_count"] == 1
    assert dart_blocks_entry("KR", "005930.KS", context)
    assert not dart_blocks_entry("US", "005930.KS", context)
    caution = dart_signal_for_symbol("000660.KS", context)
    assert dart_position_size_multiplier(caution) == Decimal("0.70")


def test_korea_opening_rejects_direction_mismatch_and_gap_chase():
    kst = ZoneInfo("Asia/Seoul")
    reference = datetime(2026, 7, 14, 9, 1, tzinfo=kst)
    context = {"opening_mode": True, "direction": "bearish"}
    long_candidate = Candidate(
        symbol="005930.KS",
        exchange="YAHOO",
        signal="DATA",
        score=Decimal("-999"),
        last=Decimal("101"),
        metrics={"opening_ready": True, "opening_gap_pct": 1.0, "opening_move_pct": 0.1},
    )
    inverse_chase = Candidate(
        symbol="114800.KS",
        exchange="YAHOO",
        signal="DATA",
        score=Decimal("-999"),
        last=Decimal("104"),
        metrics={"opening_ready": True, "opening_gap_pct": 4.0, "opening_move_pct": 0.1},
    )

    assert not is_korea_opening_entry_candidate(long_candidate, KR, context, reference)
    assert not is_korea_opening_entry_candidate(inverse_chase, KR, context, reference)


def test_five_minute_confirmation_ignores_open_bucket():
    points = [
        {"time": f"2026-07-13T22:{minute:02d}:00+09:00", "price": price}
        for minute, price in [(15, 100), (20, 101), (25, 102), (30, 103), (35, 104), (40, 90)]
    ]
    reference = datetime(2026, 7, 13, 22, 42, tzinfo=ZoneInfo("Asia/Seoul"))
    assert completed_five_minute_confirmation(points, reference)


def test_us_regular_session_metrics_require_first_closed_bar():
    points = [
        {"time": "2026-07-15T15:59:00-04:00", "open": 100, "price": 100},
        {"time": "2026-07-16T09:30:00-04:00", "open": 96, "price": 96, "volume": 100},
        {"time": "2026-07-16T09:34:00-04:00", "open": 96, "price": 95, "volume": 300},
    ]

    before_close = us_regular_session_metrics(points, datetime(2026, 7, 16, 9, 34, tzinfo=ET))
    after_close = us_regular_session_metrics(points, datetime(2026, 7, 16, 9, 35, tzinfo=ET))

    assert not before_close["regular_session_5m_ready"]
    assert after_close["regular_session_5m_ready"]
    assert after_close["session_change_pct"] == -5.0
    assert after_close["open_change_pct"] == -1.042
    assert after_close["session_vwap"] == 95.25
    assert after_close["above_session_vwap"] is False
