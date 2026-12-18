from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pg8000.dbapi

from kis_us_trader.config import load_dotenv
from kis_us_trader.paper import PaperStore

from .client import KiwoomClient
from .config import KiwoomConfig
from .mock_executor import verify_expected_account
from .us_mock_executor import us_account_snapshot


US_STRATEGY_ACCOUNTS = (
    "paper-scalp",
    "paper-trend",
    "paper-conservative",
    "paper-breakout",
)


def database_connection(database_url: str) -> Any:
    parsed = urlparse(database_url)
    return pg8000.dbapi.connect(
        user=parsed.username,
        password=parsed.password,
        host=parsed.hostname,
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/"),
    )


def reset_us_virtual_accounts(
    database_url: str,
    *,
    starting_equity: Decimal,
    account_ids: tuple[str, ...] = US_STRATEGY_ACCOUNTS,
) -> dict[str, Any]:
    """Delete only local US paper history and recreate broker-sized strategy sleeves."""
    if starting_equity <= 0:
        raise ValueError("Kiwoom US equity must be positive before resetting local accounts")
    if not account_ids:
        raise ValueError("at least one US strategy account is required")
    sleeve_cash = (starting_equity / Decimal(len(account_ids))).quantize(Decimal("0.000001"))
    conn = database_connection(database_url)
    try:
        # Ensure the current schema exists without changing its structure.
        PaperStore(database_url, account_ids[0], connection=conn).ensure_schema()
        conn.autocommit = False
        cur = conn.cursor()
        try:
            cur.execute("SELECT account_id FROM paper_accounts WHERE market = 'US'")
            existing_ids = {str(row[0]) for row in cur.fetchall()}
            delete_ids = sorted(existing_ids | set(account_ids))
            placeholders = ",".join(["%s"] * len(delete_ids))
            params = list(delete_ids)
            cur.execute(
                "DELETE FROM kiwoom_us_mock_order_ledger WHERE account_id LIKE 'paper-%'",
            )
            cur.execute(
                f"DELETE FROM paper_positions WHERE account_id IN ({placeholders})",
                params,
            )
            cur.execute(
                f"DELETE FROM paper_trades WHERE account_id IN ({placeholders})",
                params,
            )
            cur.execute(
                f"DELETE FROM paper_equity_snapshots WHERE account_id IN ({placeholders})",
                params,
            )
            cur.execute(
                f"DELETE FROM paper_accounts WHERE account_id IN ({placeholders})",
                params,
            )
            for account_id in account_ids:
                cur.execute(
                    """
                    INSERT INTO paper_accounts
                        (account_id, starting_cash, cash, realized_pnl, trading_enabled, market, currency)
                    VALUES (%s, %s, %s, 0, true, 'US', 'USD')
                    """,
                    (account_id, sleeve_cash, sleeve_cash),
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.close()
    finally:
        conn.close()
    return {
        "account_ids": list(account_ids),
        "deleted_account_ids": sorted(existing_ids),
        "starting_equity": float(starting_equity),
        "sleeve_cash": float(sleeve_cash),
        "account_count": len(account_ids),
    }


def sync_from_kiwoom(
    database_url: str,
    kiwoom_env_file: str,
    *,
    clear_virtual: bool = False,
) -> dict[str, Any]:
    config = KiwoomConfig.from_env(kiwoom_env_file)
    if config.mode != "mock":
        raise PermissionError("US sync requires KIWOOM_MODE=mock")
    client = KiwoomClient(config)
    client.token()
    account_check = verify_expected_account(client)
    if not account_check["matches"]:
        raise PermissionError(
            f"Kiwoom US account mismatch: expected {account_check['expected_masked']} "
            f"actual {account_check['actual_masked']}"
        )
    account = us_account_snapshot(client)
    if not account["ready"]:
        raise RuntimeError(f"Kiwoom US mock account is not ready: {account['message']}")
    result: dict[str, Any] = {
        "time": datetime.now(timezone.utc).isoformat(),
        "account": account_check["actual_masked"],
        "equity": float(account["equity"]),
        "cash": float(account["cash"]),
        "position_value": float(account["position_value"]),
        "broker_positions": len(account["positions"]),
        "broker_trades": len(account.get("trades") or []),
        "cleared": False,
    }
    if clear_virtual:
        result["reset"] = reset_us_virtual_accounts(database_url, starting_equity=account["equity"])
        result["cleared"] = True
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync local US strategy sleeves with Kiwoom overseas mock balance")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--kiwoom-env-file", default=".env.kiwoom.us.mock")
    parser.add_argument("--clear-virtual", action="store_true", help="delete local US paper history before recreating sleeves")
    parser.add_argument("--status-file", default="logs/kiwoom-us-sync-status.json")
    args = parser.parse_args(argv)
    load_dotenv(args.env_file)
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        print("error: DATABASE_URL is required")
        return 2
    try:
        result = sync_from_kiwoom(
            database_url,
            args.kiwoom_env_file,
            clear_virtual=args.clear_virtual,
        )
    except Exception as exc:
        print(f"error: {str(exc)[:500]}")
        return 1
    path = Path(args.status_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(path)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
