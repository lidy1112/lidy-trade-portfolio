import json
from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from kis_us_trader import server


class Result:
    returncode = 0
    stdout = "state = running\npid = 12345\n"
    stderr = ""


def test_launchd_service_status_running(monkeypatch):
    monkeypatch.setattr(server.subprocess, "run", lambda *args, **kwargs: Result())

    status = server.launchd_service_status("web", "웹 서버", "com.lidy.trader.web")

    assert status["running"] is True
    assert status["state"] == "running"
    assert status["pid"] == 12345


def test_system_status_payload_reports_all_services(monkeypatch):
    monkeypatch.delenv("KIS_US_WS_ENABLED", raising=False)
    monkeypatch.delenv("KIWOOM_US_BRIDGE_ENABLED", raising=False)
    monkeypatch.setattr(
        server,
        "launchd_service_status",
        lambda key, name, label: {"key": key, "name": name, "label": label, "running": True},
    )

    payload = server.system_status_payload()

    assert payload["ok"] is True
    assert len(payload["services"]) == 7


def test_system_status_adds_kiwoom_us_websocket_only_when_enabled(monkeypatch):
    monkeypatch.setenv("KIWOOM_US_BRIDGE_ENABLED", "true")
    monkeypatch.setattr(
        server,
        "launchd_service_status",
        lambda key, name, label: {"key": key, "name": name, "label": label, "running": True},
    )

    payload = server.system_status_payload()

    assert payload["services"][-1]["key"] == "us_kiwoom_ws"
    assert len(payload["services"]) == 8


def test_kiwoom_us_bridge_runtime_reports_fresh_stream(tmp_path, monkeypatch):
    status_path = tmp_path / "us-ws.json"
    current = datetime.now(server.KST)
    status_path.write_text(
        json.dumps(
            {
                "state": "streaming",
                "detail": "미국 실시간 틱 수신",
                "updated_at": current.isoformat(),
                "last_tick_at": current.isoformat(),
                "subscribed_symbols": 200,
                "received_trades": 500,
                "persisted_trades": 500,
                "queue_depth": 0,
                "queue_capacity": 100000,
                "kiwoom_connected": True,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("KIWOOM_US_BRIDGE_STATUS_FILE", str(status_path))
    monkeypatch.setattr(server, "us_market_data_active", lambda reference=None: True)

    status = server.kiwoom_us_bridge_runtime_status(True)

    assert status["engine_state"] == "running"
    assert status["websocket_symbols"] == 200
    assert [stage["label"] for stage in status["status_stages"]] == [
        "프로세스",
        "웹소켓",
        "실시간 틱",
        "DB 저장",
    ]
    assert all(stage["state"] == "ok" for stage in status["status_stages"])


def test_paper_account_runtime_distinguishes_delay_from_stop(monkeypatch):
    monkeypatch.setattr(server, "paper_snapshot_allowed", lambda *args, **kwargs: True)
    current = datetime.now(server.KST)
    account = {
        "account_id": "kr-paper-scalp",
        "trading_enabled": True,
        "market": "KR",
    }

    delayed = server.paper_account_runtime(
        {"account": account, "snapshot": {"time": (current - timedelta(seconds=60)).isoformat()}}
    )
    stopped = server.paper_account_runtime(
        {"account": account, "snapshot": {"time": (current - timedelta(seconds=240)).isoformat()}}
    )

    assert delayed["runtime_status"] == "delayed"
    assert stopped["runtime_status"] == "stopped"


def test_system_status_adds_kis_us_websocket_only_when_enabled(monkeypatch):
    monkeypatch.setenv("KIS_US_WS_ENABLED", "true")
    monkeypatch.setattr(
        server,
        "launchd_service_status",
        lambda key, name, label: {"key": key, "name": name, "label": label, "running": True},
    )

    payload = server.system_status_payload()

    assert payload["services"][-1]["key"] == "us_kis_ws"
    assert len(payload["services"]) == 8


def test_kis_us_websocket_status_reports_fresh_stream(tmp_path, monkeypatch):
    status_path = tmp_path / "kis-us-ws.json"
    status_path.write_text(
        json.dumps(
            {
                "state": "streaming",
                "detail": "실시간 수신 중",
                "updated_at": datetime.now(server.KST).isoformat(),
                "subscribed_symbols": 40,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("KIS_US_WS_STATUS_FILE", str(status_path))

    status = server.kis_us_websocket_status()

    assert status["configured"] is True
    assert status["active"] is True
    assert status["subscribed_symbols"] == 40


def test_kiwoom_bridge_runtime_reports_receive_and_storage_stages(tmp_path, monkeypatch):
    status_path = tmp_path / "kr-ws.json"
    current = datetime.now(server.KST)
    status_path.write_text(
        json.dumps(
            {
                "state": "streaming",
                "detail": "실시간 틱 수신",
                "updated_at": current.isoformat(),
                "last_tick_at": current.isoformat(),
                "subscribed_symbols": 38,
                "received_trades": 120,
                "persisted_trades": 119,
                "queue_depth": 1,
                "queue_capacity": 100000,
                "kiwoom_connected": True,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("KIWOOM_BRIDGE_STATUS_FILE", str(status_path))
    monkeypatch.setattr(server, "korean_market_open", lambda reference=None: True)

    status = server.kiwoom_bridge_runtime_status(True)

    assert status["engine_state"] == "running"
    assert [stage["label"] for stage in status["status_stages"]] == [
        "프로세스",
        "웹소켓",
        "실시간 틱",
        "DB 저장",
    ]
    assert all(stage["state"] == "ok" for stage in status["status_stages"])
    assert status["queue_depth"] == 1


def test_kiwoom_bridge_runtime_reports_connected_process_but_stale_tick(tmp_path, monkeypatch):
    status_path = tmp_path / "kr-ws.json"
    current = datetime.now(server.KST)
    status_path.write_text(
        json.dumps(
            {
                "state": "streaming",
                "updated_at": current.isoformat(),
                "last_tick_at": (current.replace(microsecond=0) - server.timedelta(seconds=30)).isoformat(),
                "subscribed_symbols": 38,
                "kiwoom_connected": True,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("KIWOOM_BRIDGE_STATUS_FILE", str(status_path))
    monkeypatch.setenv("PAPER_KR_POSITION_MAX_TICK_AGE_SECONDS", "10")
    monkeypatch.setattr(server, "korean_market_open", lambda reference=None: True)

    status = server.kiwoom_bridge_runtime_status(True)

    assert status["engine_state"] == "error"
    assert status["status_stages"][0]["state"] == "ok"
    assert status["status_stages"][1]["state"] == "ok"
    assert status["status_stages"][2]["state"] == "error"


def test_system_status_uses_database_runtime_in_container_mode(monkeypatch):
    expected = [
        {"key": "web", "running": True},
        {"key": "us_collector", "running": True},
        {"key": "us_paper", "running": True, "engine_state": "waiting_entry"},
        {"key": "kr_collector", "running": True},
        {"key": "kr_paper", "running": True, "engine_state": "market_closed"},
    ]
    monkeypatch.setenv("LIDY_DEPLOYMENT_MODE", "container")
    monkeypatch.setattr(server, "container_system_services", lambda database_url: expected)
    monkeypatch.setattr(
        server,
        "market_intelligence_runtime_status",
        lambda: {"key": "market_intelligence", "running": True, "engine_state": "running"},
    )
    state = type("State", (), {"database_url": "postgresql://db"})()

    payload = server.system_status_payload(state)

    assert payload["ok"] is True
    assert payload["services"] == expected


def test_kiwoom_number_parses_zero_padded_account_values():
    assert server.kiwoom_number("000000010000000") == 10_000_000
    assert server.kiwoom_number("-000000000001234") == -1234


def test_kiwoom_domestic_snapshot_uses_orderable_cash_and_broker_total_pnl():
    result = server.build_kiwoom_mock_account_snapshot(
        {
            "entr": "000000010000000",
            "ord_alow_amt": "000000003160750",
            "d2_entra": "000000003160750",
        },
        {
            "prsm_dpst_aset_amt": "000000009268525",
            "tot_evlt_amt": "000000006107775",
            "tot_pur_amt": "000000006815400",
            "tot_evlt_pl": "-00000000731475",
            "tot_prft_rt": "-00000010.73",
            "acnt_evlt_remn_indv_tot": [
                {
                    "stk_cd": "A0197X0",
                    "stk_nm": "SOL SK하이닉스선물단일종목인버스2X",
                    "rmnd_qty": "000000000000555",
                    "pur_pric": "000000000012280",
                    "cur_prc": "000000011005",
                    "evlt_amt": "000000006107775",
                    "evltv_prft": "-00000000752845",
                    "prft_rt": "-00000011.05",
                }
            ],
        },
    )

    assert result["deposit_balance"] == 10_000_000
    assert result["cash"] == result["orderable_cash"] == 3_160_750
    assert result["cash"] + result["position_value"] == result["equity"]
    assert result["total_pnl"] == -731_475
    assert result["unrealized_pnl"] == -731_475
    assert result["realized_pnl"] == 0
    assert result["return_pct"] == -7.31475
    assert result["positions"][0]["symbol"] == "0197X0.KS"


def test_kiwoom_domestic_snapshot_includes_realized_loss_in_account_pnl():
    result = server.build_kiwoom_mock_account_snapshot(
        {"entr": "100000000", "ord_alow_amt": "99000000"},
        {
            "prsm_dpst_aset_amt": "99500000",
            "tot_evlt_amt": "250000",
            "tot_pur_amt": "260000",
            "tot_evlt_pl": "-12000",
            "acnt_evlt_remn_indv_tot": [],
        },
        starting_equity=100_000_000,
    )

    assert result["unrealized_pnl"] == -12_000
    assert result["realized_pnl"] == -488_000
    assert result["total_pnl"] == -500_000
    assert result["return_pct"] == -0.5


def test_kiwoom_domestic_account_uses_mock_env_capital_basis(monkeypatch):
    class Config:
        mode = "mock"
        starting_equity = 100_000_000

    class Client:
        def __init__(self, _config):
            pass

        def domestic_deposit(self, _query_type):
            return {"entr": "74606962", "ord_alow_amt": "89217146"}

        def domestic_balance(self, _exchange):
            return {
                "prsm_dpst_aset_amt": "89217146",
                "tot_evlt_amt": "0",
                "tot_pur_amt": "0",
                "tot_evlt_pl": "0",
                "acnt_evlt_remn_indv_tot": [],
                "return_msg": "정상",
            }

    monkeypatch.setattr(server.KiwoomRestConfig, "from_env", lambda _path: Config())
    monkeypatch.setattr(server, "KiwoomRestClient", Client)
    monkeypatch.setattr(
        server,
        "verify_expected_account",
        lambda _client: {
            "matches": True,
            "expected_masked": "****-8402",
            "actual_masked": "****-8402",
        },
    )
    monkeypatch.setattr(server, "read_domestic_execution_cache", lambda: {"cntr": []})
    server._KIWOOM_ACCOUNT_CACHE = None

    result = server.kiwoom_mock_account_snapshot(force=True)

    assert result["starting_equity"] == 100_000_000
    assert result["equity"] == 89_217_146
    assert result["total_pnl"] == -10_782_854
    assert result["realized_pnl"] == -10_782_854
    assert result["return_pct"] == -10.782854
    server._KIWOOM_ACCOUNT_CACHE = None


def test_kiwoom_domestic_execution_trades_normalize_broker_fill():
    result = server.kiwoom_domestic_execution_trades(
        {
            "cntr": [
                {
                    "ord_no": "0108736",
                    "stk_nm": "삼성전자",
                    "io_tp_nm": "+매수",
                    "ord_qty": "1",
                    "cntr_pric": "243250",
                    "cntr_qty": "1",
                    "ord_tm": "123206",
                    "stk_cd": "005930",
                    "tdy_trde_cmsn": "0",
                    "tdy_trde_tax": "0",
                }
            ]
        }
    )

    assert len(result) == 1
    assert result[0]["account_id"] == "kiwoom-mock-broker"
    assert result[0]["side"] == "BUY"
    assert result[0]["symbol"] == "005930.KS"
    assert result[0]["name"] == "삼성전자"
    assert result[0]["qty"] == 1
    assert result[0]["price"] == 243250
    assert result[0]["notional"] == 243250


def test_kiwoom_domestic_sell_uses_weighted_average_broker_entry_price():
    result = server.kiwoom_domestic_execution_trades(
        {
            # Kiwoom commonly returns newest fills first.
            "cntr": [
                {
                    "ord_no": "3",
                    "stk_nm": "삼성전자",
                    "io_tp_nm": "-매도",
                    "cntr_pric": "72000",
                    "cntr_qty": "3",
                    "ord_tm": "131644",
                    "stk_cd": "005930",
                    "tdy_trde_cmsn": "300",
                    "tdy_trde_tax": "400",
                },
                {
                    "ord_no": "2",
                    "stk_nm": "삼성전자",
                    "io_tp_nm": "+매수",
                    "cntr_pric": "71000",
                    "cntr_qty": "2",
                    "ord_tm": "131500",
                    "stk_cd": "005930",
                    "tdy_trde_cmsn": "200",
                    "tdy_trde_tax": "0",
                },
                {
                    "ord_no": "1",
                    "stk_nm": "삼성전자",
                    "io_tp_nm": "+매수",
                    "cntr_pric": "70000",
                    "cntr_qty": "1",
                    "ord_tm": "131400",
                    "stk_cd": "005930",
                    "tdy_trde_cmsn": "100",
                    "tdy_trde_tax": "0",
                },
            ]
        }
    )

    sell = result[0]
    assert sell["side"] == "SELL"
    assert sell["entry_price"] == pytest.approx((70000 + 71000 * 2) / 3)
    assert sell["exit_price"] == 72000
    assert sell["cost_basis"] == pytest.approx(212300)
    assert sell["realized_pnl"] == pytest.approx(3000)
    assert sell["return_pct"] == pytest.approx(3000 / 212300 * 100)


def test_attach_kiwoom_mock_balance_uses_broker_totals(monkeypatch):
    monkeypatch.setattr(
        server,
        "kiwoom_mock_account_snapshot",
        lambda: {
            "connected": True,
            "balance_source": "mock",
            "time": "2026-07-17T01:00:00+09:00",
            "cash": 80_000_000,
            "equity": 100_000_000,
            "position_value": 20_000_000,
            "unrealized_pnl": 1_000_000,
            "positions": [{"symbol": "005930"}],
        },
    )
    payload = {
        "account": {"market": "KR", "cash": 1},
        "snapshot": {"equity": 1},
    }
    result = server.attach_kiwoom_mock_balance(payload)
    assert result["account"]["cash"] == 80_000_000
    assert result["snapshot"]["equity"] == 100_000_000
    assert result["snapshot"]["open_positions"] == 1


def test_attach_kiwoom_us_mock_balance_uses_us_broker_totals(monkeypatch):
    monkeypatch.setattr(
        server,
        "kiwoom_us_mock_account_snapshot",
        lambda: {
            "connected": True,
            "balance_source": "kiwoom-us-mock",
            "time": "2026-07-20T09:00:00+09:00",
            "cash": 40_000,
            "equity": 50_000,
            "position_value": 10_000,
            "unrealized_pnl": 100,
            "positions": [{"symbol": "AAPL"}],
        },
    )
    payload = {"account": {"market": "US", "cash": 1}, "snapshot": {"equity": 1}}
    result = server.attach_kiwoom_mock_balance(payload)
    assert result["account"]["cash"] == 40_000
    assert result["snapshot"]["equity"] == 50_000
    assert result["snapshot"]["open_positions"] == 1


def test_reconcile_kiwoom_us_metrics_uses_one_pnl_basis_and_cash_gap():
    account = {
        "starting_equity": Decimal("100000"),
        "cash": Decimal("93243.266"),
        "position_value": Decimal("0"),
        # A closed account must not inherit the old header P/L as unrealized.
        "unrealized_pnl": Decimal("0"),
        "realized_pnl": Decimal("0"),
    }

    result = server.reconcile_kiwoom_us_account_metrics(
        account,
        Decimal("863.5048"),
    )

    assert result["realized_pnl"] == Decimal("863.5048")
    assert result["unrealized_pnl"] == Decimal("0")
    assert result["total_pnl"] == Decimal("863.5048")
    assert result["equity"] == Decimal("100863.5048")
    assert result["settlement_pending"] == Decimal("7620.2388")
    assert result["return_pct"] == Decimal("0.863504800")
