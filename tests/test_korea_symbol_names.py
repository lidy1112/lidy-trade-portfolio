from kis_us_trader import server


def test_missing_korean_tick_name_is_resolved_and_cached(monkeypatch):
    symbol = "000850.KS"
    server.KOREA_SYMBOL_NAME_CACHE.pop(symbol, None)
    calls = []
    monkeypatch.setattr(server, "fetch_korea_symbol_name", lambda value: calls.append(value) or "화천기공")

    first = server.enrich_korean_tick_names([{"symbol": symbol, "name": None}])
    second = server.enrich_korean_tick_names([{"symbol": symbol, "name": None}])

    assert first[0]["name"] == "화천기공"
    assert second[0]["name"] == "화천기공"
    assert calls == [symbol]


def test_korean_paper_trades_include_fixed_target_name():
    payload = {
        "account": {"market": "KR"},
        "positions": [{"symbol": "0197X0.KS"}],
        "trades": [{"symbol": "0197X0.KS", "side": "BUY"}],
    }

    result = server.enrich_korean_paper_payload(payload)

    assert result["positions"][0]["name"] == "SOL SK하이닉스선물단일종목인버스2X"
    assert result["trades"][0]["name"] == "SOL SK하이닉스선물단일종목인버스2X"


def test_korean_broker_rows_share_canonical_symbol_and_name():
    broker = {
        "positions": [{"symbol": "A022100", "name": "022100"}],
        "trades": [
            {"symbol": "022100", "name": ""},
            {"symbol": "022100", "name": "022100"},
        ],
    }

    result = server.apply_korean_broker_symbol_names(
        broker,
        {"022100": {"symbol": "022100.KS", "name": "포스코DX"}},
    )

    assert result["positions"][0]["symbol"] == "022100.KS"
    assert result["positions"][0]["name"] == "포스코DX"
    assert {row["symbol"] for row in result["trades"]} == {"022100.KS"}
    assert {row["name"] for row in result["trades"]} == {"포스코DX"}
