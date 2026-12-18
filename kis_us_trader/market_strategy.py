from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal
from typing import Any


@dataclass(frozen=True)
class MarketProfile:
    market: str
    opening_hour: int
    opening_minute: int
    max_trend_60m_pct: Decimal
    max_momentum_5m_pct: Decimal
    require_closed_5m: bool = True


KR_PROFILE = MarketProfile(
    market="KR",
    opening_hour=9,
    opening_minute=0,
    max_trend_60m_pct=Decimal("12.0"),
    max_momentum_5m_pct=Decimal("3.0"),
)

US_PROFILE = MarketProfile(
    market="US",
    opening_hour=9,
    opening_minute=30,
    max_trend_60m_pct=Decimal("6.0"),
    max_momentum_5m_pct=Decimal("2.0"),
)


def profile_for(market: str) -> MarketProfile:
    return KR_PROFILE if market.upper() == "KR" else US_PROFILE


def market_entry_allowed(
    market: str,
    metrics: dict[str, Any],
    *,
    symbol: str,
    inverse_symbols: set[str],
    defensive_market: bool,
    allow_low_price: bool = False,
    opening_override: bool = False,
    rebound_override: bool = False,
    provisional_override: bool = False,
    max_momentum_5m_pct: Decimal | None = None,
) -> bool:
    profile = profile_for(market)
    if (
        profile.require_closed_5m
        and not bool(metrics.get("confirmed_5m"))
        and not opening_override
        and not provisional_override
    ):
        return False
    if market.upper() == "US" and not bool(metrics.get("regular_session_5m_ready")):
        return False
    trend = Decimal(str(metrics.get("trend_60m") or 0))
    momentum_5m = Decimal(str(metrics.get("momentum_5m") or 0))
    last = Decimal(str(metrics.get("last") or 0))
    # Avoid buying after an already extended impulse.  These values are
    # percentages because score_points exposes 3.0 for a three-percent move.
    momentum_ceiling = max_momentum_5m_pct or profile.max_momentum_5m_pct
    # In a defensive US regime, inverse ETFs are the intended hedge.  Give
    # them a slightly wider burst allowance so a confirmed reversal is not
    # rejected by the ordinary long-entry chase guard.  Long equities keep the
    # stricter 2% profile ceiling.
    if (
        market.upper() == "US"
        and defensive_market
        and symbol in inverse_symbols
        and max_momentum_5m_pct is None
    ):
        try:
            inverse_ceiling = Decimal(
                os.getenv("PAPER_US_AGGRESSIVE_INVERSE_MAX_MOMENTUM_5M", "3.0").strip()
            )
        except (TypeError, ValueError):
            inverse_ceiling = Decimal("3.0")
        momentum_ceiling = max(momentum_ceiling, inverse_ceiling)
    if trend > profile.max_trend_60m_pct or momentum_5m > momentum_ceiling:
        return False
    if market.upper() == "KR":
        is_inverse = symbol in inverse_symbols
        try:
            min_entry_price = Decimal(os.getenv("PAPER_KR_MIN_ENTRY_PRICE", "5000"))
        except (TypeError, ValueError):
            min_entry_price = Decimal("5000")
        min_entry_price = max(Decimal("0"), min_entry_price)
        if not is_inverse and last < min_entry_price and not allow_low_price:
            return False
        if not opening_override and not rebound_override and not is_inverse and (
            trend < Decimal("0.15") or momentum_5m < Decimal("0.10")
        ):
            return False
        if defensive_market != is_inverse:
            return False
    elif defensive_market and symbol not in inverse_symbols:
        # When QQQ/news context is decisively bearish, keep collecting prices
        # but only permit inverse instruments to become new US positions.
        return False
    return True


def candidate_sort_key(market: str, metrics: dict[str, Any], score: Decimal) -> tuple[Decimal, ...]:
    trend = Decimal(str(metrics.get("trend_60m") or -999))
    momentum_15m = Decimal(str(metrics.get("momentum_15m") or -999))
    momentum_5m = Decimal(str(metrics.get("momentum_5m") or -999))
    volume_spike = Decimal(str(metrics.get("volume_spike") or 0))
    volatility = Decimal(str(metrics.get("volatility_60m") or 0))
    rebound_edge = Decimal("0.75") if metrics.get("technical_rebound") else Decimal("0")
    if market.upper() == "KR":
        # Korean top-gainer lists are noisy: reward fresh momentum and volume,
        # but demote highly volatile names that are commonly late-stage chases.
        quality = momentum_5m + volume_spike * Decimal("0.20") - volatility * Decimal("0.15")
        return quality + rebound_edge, momentum_15m, trend, score
    # US large caps tend to sustain broader trends; prioritize 15/60-minute
    # alignment over the latest one-minute burst.
    quality = trend * Decimal("0.45") + momentum_15m * Decimal("0.40") + volume_spike * Decimal("0.15")
    return quality + rebound_edge, trend, momentum_15m, score
