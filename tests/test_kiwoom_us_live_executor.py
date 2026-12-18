from pathlib import Path

from kiwoom_trader.us_live_executor import LiveExecutorSettings


def test_live_executor_defaults_to_validation_only(monkeypatch, tmp_path: Path):
    monkeypatch.delenv("KIWOOM_US_LIVE_AUTO_ENABLED", raising=False)
    monkeypatch.setenv("KIWOOM_US_LIVE_AUTO_STATUS_FILE", str(tmp_path / "status.json"))
    settings = LiveExecutorSettings.from_env()
    assert settings.auto_enabled is False
    assert settings.poll_seconds == 5
    assert settings.confirmation == "LIVE-AUTO"


def test_live_executor_auto_switch_is_explicit(monkeypatch):
    monkeypatch.setenv("KIWOOM_US_LIVE_AUTO_ENABLED", "true")
    monkeypatch.setenv("KIWOOM_US_LIVE_AUTO_POLL_SECONDS", "2")
    settings = LiveExecutorSettings.from_env()
    assert settings.auto_enabled is True
    assert settings.poll_seconds == 2
