from datetime import datetime, timezone
from decimal import Decimal

from kis_us_trader.collector import tick_row


def test_tick_row_exposes_korean_security_name():
    row = [
        "000150.KS",
        "KIWOOM",
        Decimal("1316000"),
        Decimal("1500"),
        None,
        None,
        datetime(2026, 7, 15, tzinfo=timezone.utc),
        "regular",
        "두산",
    ]

    assert tick_row(row)["name"] == "두산"
