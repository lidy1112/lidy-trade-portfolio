import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from kiwoom_trader.client import KiwoomClient, KiwoomError
from kiwoom_trader.config import KiwoomConfig


class Response:
    ok = True
    status_code = 200
    def __init__(self, data): self.data = data
    def json(self): return self.data


class Session:
    def __init__(self): self.calls = []
    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if url.endswith("/oauth2/token"):
            return Response({"return_code": 0, "token": "safe-token", "expires_dt": "20991231235959"})
        return Response({"return_code": 0, "stk_nm": "삼성전자"})


def config(tmp_path: Path, enabled=False):
    return KiwoomConfig("app", "secret", "mock", enabled, tmp_path / "token.json")


def test_combined_credentials_file_uses_app_key_then_secret(tmp_path, monkeypatch):
    path = tmp_path / "mock.txt"
    path.write_text("mock-app-key\nmock-app-secret\n", encoding="utf-8")
    monkeypatch.setenv("KIWOOM_CREDENTIALS_FILE", str(path))
    monkeypatch.setenv("KIWOOM_MODE", "mock")
    monkeypatch.delenv("KIWOOM_APP_KEY", raising=False)
    monkeypatch.delenv("KIWOOM_SECRET_KEY", raising=False)
    loaded = KiwoomConfig.from_env(tmp_path / "missing.env")
    assert loaded.app_key == "mock-app-key"
    assert loaded.secret_key == "mock-app-secret"


def test_expected_account_is_loaded_from_env_file(tmp_path, monkeypatch):
    monkeypatch.delenv("KIWOOM_EXPECTED_ACCOUNT", raising=False)
    path = tmp_path / "mock.env"
    path.write_text(
        "KIWOOM_MODE=mock\nKIWOOM_APP_KEY=app\nKIWOOM_SECRET_KEY=secret\n"
        "KIWOOM_EXPECTED_ACCOUNT=0000-0000\n",
        encoding="utf-8",
    )

    assert KiwoomConfig.from_env(path).expected_account == "0000-0000"


def test_env_files_remain_isolated_in_one_process(tmp_path, monkeypatch):
    for name in (
        "KIWOOM_MODE", "KIWOOM_APP_KEY", "KIWOOM_SECRET_KEY",
        "KIWOOM_APP_KEY_FILE", "KIWOOM_SECRET_KEY_FILE", "KIWOOM_CREDENTIALS_FILE",
    ):
        monkeypatch.delenv(name, raising=False)
    live = tmp_path / "live.env"
    mock = tmp_path / "mock.env"
    live.write_text("KIWOOM_MODE=live\nKIWOOM_APP_KEY=live-app\nKIWOOM_SECRET_KEY=live-secret\n")
    mock.write_text("KIWOOM_MODE=mock\nKIWOOM_APP_KEY=mock-app\nKIWOOM_SECRET_KEY=mock-secret\n")
    live_config = KiwoomConfig.from_env(live)
    mock_config = KiwoomConfig.from_env(mock)
    assert (live_config.mode, live_config.app_key) == ("live", "live-app")
    assert (mock_config.mode, mock_config.app_key) == ("mock", "mock-app")


def test_starting_equity_uses_the_market_key_from_each_env_file(tmp_path, monkeypatch):
    monkeypatch.setenv("KIWOOM_US_MOCK_STARTING_EQUITY", "999999")
    monkeypatch.delenv("KIWOOM_MOCK_STARTING_EQUITY", raising=False)
    domestic = tmp_path / "domestic.env"
    overseas = tmp_path / "overseas.env"
    domestic.write_text(
        "KIWOOM_MODE=mock\nKIWOOM_APP_KEY=app\nKIWOOM_SECRET_KEY=secret\n"
        "KIWOOM_MOCK_STARTING_EQUITY=100000000\n",
        encoding="utf-8",
    )
    overseas.write_text(
        "KIWOOM_MODE=mock\nKIWOOM_APP_KEY=app\nKIWOOM_SECRET_KEY=secret\n"
        "KIWOOM_US_MOCK_STARTING_EQUITY=100000\n",
        encoding="utf-8",
    )

    assert KiwoomConfig.from_env(domestic).starting_equity == 100_000_000
    # The matching process environment still has precedence over the value in
    # its own file, preserving the existing explicit-override behavior.
    assert KiwoomConfig.from_env(overseas).starting_equity == 999_999


def test_token_is_cached_with_private_permissions(tmp_path):
    session = Session(); client = KiwoomClient(config(tmp_path), session)
    assert client.token() == "safe-token"
    assert client.token() == "safe-token"
    assert len(session.calls) == 1
    assert oct((tmp_path / "token.json").stat().st_mode & 0o777) == "0o600"


def test_valid_cached_token_keeps_read_only_client_alive_without_key_files(tmp_path):
    token_path = tmp_path / "token.json"
    token_path.write_text(
        json.dumps(
            {
                "token": "cached-token",
                "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
            }
        )
    )
    session = Session()
    client = KiwoomClient(KiwoomConfig("", "", "mock", False, token_path), session)

    assert client.token() == "cached-token"
    assert session.calls == []


def test_invalid_cached_token_is_refreshed_and_request_is_retried(tmp_path):
    token_path = tmp_path / "token.json"
    token_path.write_text(
        json.dumps(
            {
                "token": "invalid-token",
                "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
            }
        )
    )

    class RetrySession(Session):
        def __init__(self):
            super().__init__()
            self.quote_calls = 0

        def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            if url.endswith("/oauth2/token"):
                return Response({"return_code": 0, "token": "fresh-token", "expires_dt": "20991231235959"})
            self.quote_calls += 1
            if self.quote_calls == 1:
                return Response({"return_code": 8005, "return_msg": "Token이 유효하지 않습니다[8005:Token이 유효하지 않습니다]"})
            return Response({"return_code": 0, "stk_nm": "삼성전자"})

    session = RetrySession()
    client = KiwoomClient(KiwoomConfig("app", "secret", "mock", False, token_path), session)

    assert client.domestic_quote("005930")["stk_nm"] == "삼성전자"
    assert session.quote_calls == 2
    assert json.loads(token_path.read_text())["token"] == "fresh-token"


def test_quote_uses_official_tr_and_path(tmp_path):
    session = Session(); result = KiwoomClient(config(tmp_path), session).domestic_quote("005930")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/dostk/stkinfo")
    assert kwargs["headers"]["api-id"] == "ka10001"
    assert result["stk_nm"] == "삼성전자"


def test_order_is_locked_by_default(tmp_path):
    with pytest.raises(KiwoomError, match="locked"):
        KiwoomClient(config(tmp_path)).domestic_order("buy", "005930", 1)


def test_top_gainers_uses_ranking_api(tmp_path):
    session = Session(); KiwoomClient(config(tmp_path), session).domestic_top_gainers("001")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/dostk/rkinfo")
    assert kwargs["headers"]["api-id"] == "ka10027"
    assert kwargs["json"]["mrkt_tp"] == "001"


def test_domestic_deposit_uses_account_api(tmp_path):
    session = Session(); KiwoomClient(config(tmp_path), session).domestic_deposit("3")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/dostk/acnt")
    assert kwargs["headers"]["api-id"] == "kt00001"
    assert kwargs["json"] == {"qry_tp": "3"}


def test_domestic_executions_uses_filled_order_api(tmp_path):
    session = Session(); KiwoomClient(config(tmp_path), session).domestic_executions()
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/dostk/acnt")
    assert kwargs["headers"]["api-id"] == "ka10076"
    assert kwargs["json"] == {
        "stk_cd": "", "qry_tp": "0", "sell_tp": "0", "ord_no": "", "stex_tp": "0"
    }


def test_domestic_accounts_uses_linked_account_api(tmp_path):
    session = Session(); KiwoomClient(config(tmp_path), session).domestic_accounts()
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/dostk/acnt")
    assert kwargs["headers"]["api-id"] == "ka00001"
    assert kwargs["json"] == {}


def test_domestic_margin_capacity_uses_official_account_tr(tmp_path):
    session = Session(); KiwoomClient(config(tmp_path), session).domestic_margin_capacity("005930", "100000")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/dostk/acnt")
    assert kwargs["headers"]["api-id"] == "kt00011"
    assert kwargs["json"] == {"stk_cd": "005930", "uv": "100000"}


def test_domestic_credit_order_uses_credit_endpoint_when_explicitly_enabled(tmp_path):
    session = Session(); client = KiwoomClient(config(tmp_path, enabled=True), session)
    client.domestic_credit_order("sell", "005930", 3, market=True)
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/dostk/crdordr")
    assert kwargs["headers"]["api-id"] == "kt10007"
    assert kwargs["json"]["crd_deal_tp"] == "99"
    assert kwargs["json"]["crd_loan_dt"] == ""


def test_us_quote_uses_official_market_condition_api(tmp_path):
    session = Session(); KiwoomClient(config(tmp_path), session).us_quote("AAPL", "ND")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/us/mrkcond")
    assert kwargs["headers"]["api-id"] == "usa20100"
    assert kwargs["json"] == {"stex_tp": "ND", "stk_cd": "AAPL"}


def test_us_account_queries_use_official_trs(tmp_path):
    session = Session(); client = KiwoomClient(config(tmp_path), session)
    client.us_balance("ND", "BRK.B")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/us/acnt")
    assert kwargs["headers"]["api-id"] == "ust21070"
    assert kwargs["json"] == {"stex_tp": "ND", "stk_cd": "BRK/B"}

    client.us_deposit()
    assert session.calls[-1][1]["headers"]["api-id"] == "ust21110"
    client.us_open_orders()
    assert session.calls[-1][1]["headers"]["api-id"] == "ust21050"
    client.us_executions()
    assert session.calls[-1][1]["headers"]["api-id"] == "ust21510"


def test_us_orderable_uses_official_tr_and_uv_field(tmp_path):
    session = Session(); KiwoomClient(config(tmp_path), session).us_orderable("AAPL", "333.74", "ND")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/us/ordr")
    assert kwargs["headers"]["api-id"] == "ust31490"
    assert kwargs["json"] == {"stex_tp": "ND", "stk_cd": "AAPL", "uv": "333.74"}


def test_us_market_order_is_locked_and_uses_integer_quantity(tmp_path):
    with pytest.raises(KiwoomError, match="locked"):
        KiwoomClient(config(tmp_path)).us_order("buy", "AAPL", 1)

    session = Session(); client = KiwoomClient(config(tmp_path, enabled=True), session)
    client.us_order("sell", "BRK.B", 2, exchange="NY", market=True)
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/us/ordr")
    assert kwargs["headers"]["api-id"] == "ust20001"
    assert kwargs["json"] == {
        "stex_tp": "NY", "stk_cd": "BRK/B", "ord_qty": "2", "ord_uv": "", "trde_tp": "03"
    }


def test_us_cancel_order_uses_original_order_number(tmp_path):
    session = Session(); client = KiwoomClient(config(tmp_path, enabled=True), session)
    client.us_cancel_order("1234567", "BRK.B", "NY")
    url, kwargs = session.calls[-1]
    assert url.endswith("/api/us/ordr")
    assert kwargs["headers"]["api-id"] == "ust20003"
    assert kwargs["json"] == {"orig_ord_no": "1234567", "stex_tp": "NY", "stk_cd": "BRK/B"}
