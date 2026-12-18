from pathlib import Path
from types import SimpleNamespace

from kis_us_trader import server


class FakeCursor:
    def execute(self, _query, _params=None):
        pass

    def fetchall(self):
        return [("kr-paper-scalp",)]

    def close(self):
        pass


class FakeConnection:
    def __init__(self):
        self.autocommit = False

    def cursor(self):
        return FakeCursor()

    def close(self):
        pass


def test_auth_connection_does_not_apply_schema_on_read(monkeypatch):
    connection = FakeConnection()
    monkeypatch.setattr(server.pg8000.dbapi, "connect", lambda **_kwargs: connection)
    monkeypatch.setattr(
        server,
        "ensure_auth_schema",
        lambda _connection: (_ for _ in ()).throw(AssertionError("schema DDL in read path")),
    )

    result = server.auth_conn(SimpleNamespace(database_url="postgresql://user:pass@localhost/db"))

    assert result is connection
    assert connection.autocommit is True


def test_active_account_read_does_not_apply_paper_schema(monkeypatch):
    class FakeStore:
        def __init__(self, *_args, **_kwargs):
            self.conn = FakeConnection()

        def ensure_schema(self):
            raise AssertionError("schema DDL in read path")

        def close(self):
            pass

    monkeypatch.setattr(server, "PaperStore", FakeStore)

    assert server.active_paper_account_ids("postgresql://test") == ["kr-paper-scalp"]


def test_dashboard_initializes_schemas_once_at_startup(monkeypatch):
    calls = []

    class FakeStore:
        def __init__(self, database_url):
            calls.append(("paper_connect", database_url))

        def ensure_schema(self):
            calls.append(("paper_schema", None))

        def close(self):
            calls.append(("paper_close", None))

    connection = FakeConnection()
    monkeypatch.setattr(server, "PaperStore", FakeStore)
    monkeypatch.setattr(server, "auth_conn", lambda _state: connection)
    monkeypatch.setattr(server, "ensure_auth_schema", lambda _connection: calls.append(("auth_schema", None)))

    server.DashboardState.initialize_database_schemas(SimpleNamespace(database_url="postgresql://test"))

    assert [name for name, _value in calls] == ["paper_connect", "paper_schema", "paper_close", "auth_schema"]


def test_hidden_realtime_and_chart_are_not_polled_by_dashboard_refresh():
    source = (
        Path(server.__file__).with_name("static").joinpath("view.js").read_text(encoding="utf-8")
    )
    refresh = source[
        source.index("async function refreshTradingDashboard") : source.index("async function startWatch")
    ]

    assert "refreshRealtime()" not in refresh
    assert "loadChart(" not in refresh
    assert "await refreshPaper()" in refresh


def test_engine_activity_shows_broker_strategy_allocation():
    source = (
        Path(server.__file__).with_name("static").joinpath("view.js").read_text(encoding="utf-8")
    )

    assert "broker_strategy_metrics?.[activity.account_id]" in source
    assert "배정자산" in source
    assert "가용현금" in source
    assert "보유평가" in source
