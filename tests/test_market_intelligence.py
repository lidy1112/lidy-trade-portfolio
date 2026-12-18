from datetime import datetime, timedelta

from kis_us_trader.market_intelligence import (
    ET,
    KST,
    build_korea_strategy_context,
    build_strategy_context,
    dart_filing_signal,
    market_context_from_candidates,
    parse_dart_filings,
    parse_bls_ics,
    parse_sec_atom,
    short_error,
)


def test_sec_atom_is_normalized_as_filing_headline():
    rows = parse_sec_atom(
        b"""<?xml version="1.0" encoding="UTF-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <entry>
            <title>8-K - Example Corp (0000000001)</title>
            <updated>2026-07-15T12:00:00-04:00</updated>
            <summary type="html">Current report</summary>
            <link href="https://www.sec.gov/Archives/example" />
          </entry>
        </feed>"""
    )

    assert rows[0]["source"] == "sec"
    assert rows[0]["kind"] == "filing"
    assert rows[0]["url"].startswith("https://www.sec.gov/")


def test_bls_calendar_keeps_future_releases_in_kst():
    reference = datetime(2026, 7, 15, 8, 0, tzinfo=ET)
    rows = parse_bls_ics(
        """BEGIN:VCALENDAR
BEGIN:VEVENT
DTSTART;TZID=US-Eastern:20260715T083000
SUMMARY:Consumer Price Index
END:VEVENT
END:VCALENDAR""",
        reference,
    )

    assert rows[0]["title"] == "Consumer Price Index"
    assert rows[0]["importance"] == 5
    assert datetime.fromisoformat(rows[0]["time"]).astimezone(KST).hour == 21


def test_qqq_weakness_selects_inverse_bias():
    rows = [
        {"symbol": "QQQ", "metrics": {"trend_60m": -0.4, "momentum_15m": -0.2}},
        {"symbol": "SQQQ", "metrics": {"trend_60m": 0.6, "momentum_15m": 0.3}},
        {"symbol": "AAPL", "metrics": {"trend_60m": -0.2}},
    ]

    context = market_context_from_candidates(rows, datetime(2026, 7, 15, 22, 20, tzinfo=KST))

    assert context["direction"] == "bearish"
    assert context["position_size_multiplier"] < 1
    assert "인버스" in context["summary"]


def test_negative_qqq_session_overrides_short_term_rebound():
    rows = [
        {
            "symbol": "QQQ",
            "metrics": {
                "trend_60m": 0.66,
                "momentum_15m": 0.48,
                "session_change_pct": -0.84,
                "open_change_pct": -0.05,
            },
        },
        {"symbol": "SQQQ", "metrics": {"trend_60m": -0.5, "momentum_15m": -0.3}},
        {"symbol": "AAPL", "metrics": {"trend_60m": 0.2}},
    ]

    context = market_context_from_candidates(rows, datetime(2026, 7, 16, 23, 45, tzinfo=KST))

    assert context["direction"] == "bearish"
    assert context["qqq_session_change_pct"] == -0.84
    assert "QQQ 당일 -0.84%" in context["summary"]


def test_technology_breakdown_overrides_positive_broad_breadth():
    rows = [
        {
            "symbol": "QQQ",
            "metrics": {
                "trend_60m": -0.30,
                "momentum_15m": -0.15,
                "session_change_pct": -0.40,
                "above_session_vwap": False,
            },
        },
        {
            "symbol": "SOXL",
            "metrics": {
                "trend_60m": -2.0,
                "momentum_15m": -0.8,
                "session_change_pct": -4.0,
                "above_session_vwap": False,
            },
        },
        {"symbol": "SOXS", "metrics": {"trend_60m": 2.0, "momentum_15m": 0.8, "session_change_pct": 4.0}},
        {"symbol": "AAPL", "metrics": {"trend_60m": 1.0}},
        {"symbol": "JPM", "metrics": {"trend_60m": 0.8}},
        {"symbol": "JNJ", "metrics": {"trend_60m": 0.6}},
    ]

    context = market_context_from_candidates(rows, datetime(2026, 7, 16, 23, 0, tzinfo=KST))

    assert context["breadth_positive_pct"] > 50
    assert context["technology_regime"] == "bearish"
    assert context["direction"] == "bearish"
    assert context["qqq_above_session_vwap"] is False
    assert context["soxl_above_session_vwap"] is False


def test_technology_vwap_recovery_can_resume_long_bias():
    rows = [
        {
            "symbol": "QQQ",
            "metrics": {
                "trend_60m": 0.67,
                "momentum_15m": 0.73,
                "session_change_pct": -1.5,
                "above_session_vwap": True,
            },
        },
        {
            "symbol": "SOXL",
            "metrics": {
                "trend_60m": 5.9,
                "momentum_15m": 6.0,
                "session_change_pct": -5.0,
                "above_session_vwap": True,
            },
        },
        {"symbol": "SOXS", "metrics": {"momentum_15m": -4.8, "session_change_pct": 5.0}},
    ]

    context = market_context_from_candidates(rows, datetime(2026, 7, 17, 23, 15, tzinfo=KST))

    assert context["technology_recovery"] is True
    assert context["technology_regime"] == "bullish_recovery"
    assert context["direction"] == "bullish"
    assert context["risk_level"] == "elevated"


def test_high_impact_event_reduces_entry_size():
    reference = datetime(2026, 7, 15, 21, 0, tzinfo=KST)
    events = [
        {
            "source": "bls",
            "title": "Consumer Price Index",
            "time": (reference + timedelta(minutes=20)).isoformat(),
            "importance": 5,
        }
    ]

    context = build_strategy_context([], events, {"direction": "neutral", "risk_level": "normal"}, reference)

    assert context["risk_level"] == "high"
    assert context["position_size_multiplier"] == 0.55
    assert context["event_risk"] == "high"


def test_api_tokens_are_redacted_from_errors(monkeypatch):
    monkeypatch.setenv("BENZINGA_API_KEY", "secret-value")

    detail = short_error(RuntimeError("request failed token=secret-value&limit=10"))

    assert "secret-value" not in detail
    assert "[redacted]" in detail


def test_dart_high_risk_filing_is_normalized_and_blocked():
    reference = datetime(2026, 7, 16, 8, 0, tzinfo=KST)
    rows = parse_dart_filings(
        [
            {
                "corp_name": "예제전자",
                "report_nm": "유상증자결정",
                "rcept_no": "20260716000001",
                "rcept_dt": "20260716",
                "stock_code": "005930",
            }
        ],
        reference,
    )

    assert dart_filing_signal("유상증자결정") == (-2, "high")
    assert rows[0]["stock_code"] == "005930"
    assert rows[0]["risk"] == "high"
    assert rows[0]["url"].endswith("20260716000001")

    context = build_korea_strategy_context(rows, {"direction": "neutral", "summary": "미국장 중립"}, reference)
    assert context["dart_blocked_codes"] == ["005930"]
    assert context["dart_high_risk_count"] == 1
    assert "진입차단" in context["summary"]
