from kis_us_trader import paper


class FakeCursor:
    def __init__(self, acquired=True):
        self.acquired = acquired
        self.executions = []
        self.closed = False

    def execute(self, sql, params):
        self.executions.append((sql, params))

    def fetchone(self):
        return [self.acquired]

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, acquired=True):
        self.autocommit = False
        self.closed = False
        self.cursor_instance = FakeCursor(acquired)

    def cursor(self):
        return self.cursor_instance

    def close(self):
        self.closed = True


def test_acquire_and_release_market_lock(monkeypatch):
    connection = FakeConnection(acquired=True)
    monkeypatch.setattr(paper.pg8000.dbapi, "connect", lambda **kwargs: connection)

    lock = paper.acquire_paper_engine_lock("postgresql://user:pass@localhost/db", "US")

    assert lock is connection
    assert connection.autocommit is True
    assert connection.cursor_instance.executions[0][1] == (paper.PAPER_ENGINE_LOCK_NAMESPACE, 1)

    connection.cursor_instance = FakeCursor()
    paper.release_paper_engine_lock(lock, "US")
    assert connection.closed is True
    assert connection.cursor_instance.executions[0][1] == (paper.PAPER_ENGINE_LOCK_NAMESPACE, 1)


def test_second_market_engine_is_rejected(monkeypatch):
    connection = FakeConnection(acquired=False)
    monkeypatch.setattr(paper.pg8000.dbapi, "connect", lambda **kwargs: connection)

    lock = paper.acquire_paper_engine_lock("postgresql://user:pass@localhost/db", "KR")

    assert lock is None
    assert connection.closed is True
    assert connection.cursor_instance.executions[0][1] == (paper.PAPER_ENGINE_LOCK_NAMESPACE, 2)


def test_paper_store_does_not_close_shared_connection():
    connection = FakeConnection()

    store = paper.PaperStore("postgresql://unused", "paper-test", connection=connection)
    store.close()

    assert store.conn is connection
    assert connection.autocommit is True
    assert connection.closed is False
