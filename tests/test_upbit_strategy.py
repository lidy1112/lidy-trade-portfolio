from upbit_trader.strategy import ema, rsi, signal

def test_indicators():
    assert ema([1,2,3],2)>2
    assert rsi(list(range(20)))==100

def test_signal_has_metrics():
    candles=[{"trade_price":100+i,"candle_acc_trade_volume":10 if i else 30} for i in range(40)]
    action, metrics=signal(candles)
    assert action in {"buy","hold"}; assert "rsi" in metrics
