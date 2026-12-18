from __future__ import annotations


# Keep the Korean directional universe in one dependency-light module so the
# signal engine and the broker executor enforce exactly the same allow-list.
KOREA_INDEX_INVERSE_SYMBOLS = frozenset({"114800.KS", "252670.KS"})
KOREA_DIRECTIONAL_LEVERAGED_SYMBOLS = frozenset(
    {"122630.KS", "0193W0.KS", "0193T0.KS"}
)
KOREA_DIRECTIONAL_INVERSE_SYMBOLS = frozenset(
    {"114800.KS", "252670.KS", "0193L0.KS", "0197X0.KS"}
)
KOREA_DIRECTIONAL_PAIRS = (
    frozenset({"122630.KS", "114800.KS", "252670.KS"}),
    frozenset({"0193W0.KS", "0193L0.KS"}),
    frozenset({"0193T0.KS", "0197X0.KS"}),
)
KOREA_DIRECTIONAL_SYMBOLS = (
    KOREA_DIRECTIONAL_LEVERAGED_SYMBOLS | KOREA_DIRECTIONAL_INVERSE_SYMBOLS
)
KOREA_DIRECTIONAL_STRATEGY_ACCOUNT_ID = "kr-paper-directional"
KOREA_DIRECTIONAL_STRATEGY_NAME = "directional-all-in"


def normalize_korea_symbol(symbol: str) -> str:
    normalized = str(symbol or "").strip().upper()
    if normalized.endswith((".KS", ".KQ")):
        return normalized
    return f"{normalized}.KS" if normalized else ""


def korea_directional_symbol_allowed(symbol: str) -> bool:
    return normalize_korea_symbol(symbol) in KOREA_DIRECTIONAL_SYMBOLS
