from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from kis_us_trader import paper


def test_tick_freshness_uses_tick_timestamp():
    current = datetime.now(timezone.utc)

    assert paper.tick_is_fresh({"time": (current - timedelta(seconds=2)).isoformat()}, 5, current)
    assert not paper.tick_is_fresh({"time": (current - timedelta(seconds=8)).isoformat()}, 5, current)
    assert not paper.tick_is_fresh({}, 5, current)


def test_korea_realtime_feed_fails_closed_when_status_is_stale(tmp_path, monkeypatch):
    status_path = tmp_path / "kr-status.json"
    current = datetime.now(timezone.utc)
    status_path.write_text(
        json.dumps(
            {
                "state": "streaming",
                "updated_at": (current - timedelta(seconds=60)).isoformat(),
                "kiwoom_connected": True,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("PAPER_KR_REQUIRE_LIVE_FEED", "true")
    monkeypatch.setenv("PAPER_KR_FEED_HEARTBEAT_MAX_AGE_SECONDS", "45")
    monkeypatch.setenv("KIWOOM_BRIDGE_STATUS_FILE", str(status_path))

    status = paper.korea_realtime_feed_status(current)

    assert status["required"] is True
    assert status["ready"] is False
    assert status["state"] == "streaming"


def test_korea_realtime_feed_accepts_fresh_connected_status(tmp_path, monkeypatch):
    status_path = tmp_path / "kr-status.json"
    current = datetime.now(timezone.utc)
    status_path.write_text(
        json.dumps(
            {
                "state": "connected",
                "updated_at": current.isoformat(),
                "last_heartbeat_at": current.isoformat(),
                "subscribed_symbols": 38,
                "kiwoom_connected": True,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("PAPER_KR_REQUIRE_LIVE_FEED", "true")
    monkeypatch.setenv("KIWOOM_BRIDGE_STATUS_FILE", str(status_path))

    status = paper.korea_realtime_feed_status(current)

    assert status["ready"] is True
    assert status["subscribed_symbols"] == 38


def test_hard_stop_triggers_for_delayed_quote_below_threshold():
    strategy = next(item for item in paper.KR_STRATEGIES if item.name == "scalp-fast")
    position = {"symbol": "114800.KS", "avg_entry": 1160.754087}

    assert paper.hard_stop_triggered(position, paper.Decimal("1127"), strategy)
    assert not paper.hard_stop_triggered(position, paper.Decimal("1156"), strategy)
