from __future__ import annotations


def ema(values: list[float], period: int) -> float:
    value, k = values[0], 2 / (period + 1)
    for x in values[1:]: value = x * k + value * (1 - k)
    return value


def rsi(values: list[float], period: int = 14) -> float:
    diffs = [b-a for a,b in zip(values[-period-1:-1], values[-period:])]
    gains = sum(max(x,0) for x in diffs) / period; losses = sum(max(-x,0) for x in diffs) / period
    return 100.0 if losses == 0 else 100 - 100/(1 + gains/losses)


def signal(candles: list[dict]) -> tuple[str, dict]:
    rows = list(reversed(candles)); closes = [float(x["trade_price"]) for x in rows]; volumes = [float(x["candle_acc_trade_volume"]) for x in rows]
    if len(closes) < 31: return "hold", {}
    fast, slow, strength = ema(closes[-20:], 7), ema(closes[-30:], 20), rsi(closes)
    avg_vol = sum(volumes[-21:-1])/20; volume_ratio = volumes[-1]/avg_vol if avg_vol else 0
    action = "buy" if fast > slow and 52 <= strength <= 72 and volume_ratio >= 1.15 else "hold"
    return action, {"price": closes[-1], "ema7": fast, "ema20": slow, "rsi": strength, "volume_ratio": volume_ratio}
