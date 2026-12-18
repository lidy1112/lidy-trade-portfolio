from __future__ import annotations

import argparse
import json

from .client import KiwoomClient
from .config import KiwoomConfig


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Cross-platform Kiwoom REST API client")
    parser.add_argument("--env-file", default=".env.kiwoom")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    quote = sub.add_parser("quote"); quote.add_argument("symbol")
    us_quote = sub.add_parser("us-quote"); us_quote.add_argument("symbol"); us_quote.add_argument("--exchange", default="ND", choices=("ND", "NY", "NA"))
    balance = sub.add_parser("balance"); balance.add_argument("--exchange", default="KRX")
    order = sub.add_parser("order")
    order.add_argument("side", choices=("buy", "sell")); order.add_argument("symbol"); order.add_argument("quantity", type=int)
    order.add_argument("--price", default=""); order.add_argument("--exchange", default="KRX"); order.add_argument("--market", action="store_true")
    order.add_argument("--confirm-live", action="store_true")
    args = parser.parse_args(argv)
    config = KiwoomConfig.from_env(args.env_file)
    client = KiwoomClient(config)
    if args.command == "status":
        client.token()
        result = {"connected": True, "mode": config.mode, "base_url": config.base_url, "orders_enabled": config.live_trading_enabled}
    elif args.command == "quote": result = client.domestic_quote(args.symbol)
    elif args.command == "us-quote": result = client.us_quote(args.symbol, args.exchange)
    elif args.command == "balance": result = client.domestic_balance(args.exchange)
    else:
        if not args.confirm_live:
            parser.error("order requires --confirm-live")
        result = client.domestic_order(args.side, args.symbol, args.quantity, price=args.price, exchange=args.exchange, market=args.market)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
