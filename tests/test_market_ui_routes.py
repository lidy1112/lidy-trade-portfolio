import inspect

from kis_us_trader import server


def test_market_trading_screens_have_dedicated_navigation_and_routes():
    assert 'data-main-tab="trading-us"' in server.INDEX_HTML
    assert 'data-main-tab="trading-kr"' in server.INDEX_HTML
    assert 'data-main-tab="trading"' not in server.INDEX_HTML
    assert 'data-tab-panel="trading"' in server.INDEX_HTML


def test_market_api_routes_are_explicitly_partitioned():
    assert 'parsed.path in {"/", "/trade", "/trade/us", "/trade/kr", "/live/us", "/live/kr"}' in inspect.getsource(server.build_handler)
