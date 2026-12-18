from bithumb_trader.config import Config
from bithumb_trader.client import BithumbClient

def test_defaults():
    c=Config(database_url="postgresql://x:x@localhost/x")
    assert c.mode=="paper" and c.db_schema=="bithumb"

def test_client_url(): assert BithumbClient.base_url=="https://api.bithumb.com"
