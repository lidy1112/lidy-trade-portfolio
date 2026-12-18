from __future__ import annotations

import argparse
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from .client import KISClient, KISError, pretty_json
from .config import KISConfig
from .server import main as server_main

KST = timezone(timedelta(hours=9))


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    config = KISConfig.from_env(args.env_file)
    client = KISClient(config)

    try:
        if args.command == "token":
            token = client.issue_access_token(force=args.force)
            print(token[:12] + "..." + token[-8:])
            return 0
        if args.command == "quote":
            quote = client.quote(args.symbol, args.exchange)
            print(pretty_json({"symbol": quote.symbol, "exchange": quote.exchange, "price": quote.price, "raw": quote.raw}))
            return 0
        if args.command == "detail":
            print(pretty_json(client.price_detail(args.symbol, args.exchange)))
            return 0
        if args.command == "balance":
            print(pretty_json(client.balance(args.exchange, args.currency)))
            return 0
        if args.command == "kr-quote":
            quote = client.domestic_quote(args.symbol, args.market_division)
            print(pretty_json({"symbol": quote.symbol, "exchange": quote.exchange, "price": quote.price, "raw": quote.raw}))
            return 0
        if args.command == "kr-chart":
            print(pretty_json(client.domestic_minute_chart(args.symbol, args.hour, args.market_division)))
            return 0
        if args.command == "kr-balance":
            print(pretty_json(client.domestic_balance(args.after_hours)))
            return 0
        if args.command == "kr-buyable":
            print(pretty_json(client.domestic_buyable(args.symbol, args.price, args.order_type)))
            return 0
        if args.command == "kr-executions":
            print(pretty_json(client.domestic_executions(args.start_date, args.end_date, args.symbol, args.execution)))
            return 0
        if args.command == "kr-cancel":
            print(pretty_json(client.domestic_cancel_order(args.order_no, args.organization_no, args.quantity, args.price, args.order_type, args.exchange, args.revise, not args.partial, args.execute)))
            return 0
        if args.command == "kr-order":
            print(pretty_json(client.domestic_order(args.side, args.symbol, args.quantity, args.limit_price, args.order_type, args.exchange, args.execute)))
            return 0
        if args.command == "order":
            result = client.order(
                args.side,
                args.symbol,
                args.quantity,
                args.limit_price,
                args.exchange,
                args.order_type,
                args.execute,
            )
            print(pretty_json(result))
            return 0
        if args.command == "watch":
            watch(client, args.symbols, args.exchange, args.interval, args.stop_above, args.stop_below)
            return 0
        if args.command == "ui":
            return server_main(["--host", args.host, "--port", str(args.port), "--env-file", args.env_file])
    except (KISError, ValueError, KeyboardInterrupt) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    parser.print_help()
    return 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Lidy Trade command line helper")
    parser.add_argument("--env-file", default=".env", help="dotenv file path")
    sub = parser.add_subparsers(dest="command", required=True)

    token = sub.add_parser("token", help="issue/check access token")
    token.add_argument("--force", action="store_true", help="ignore cached token")

    quote = sub.add_parser("quote", help="get current execution price")
    quote.add_argument("symbol")
    quote.add_argument("--exchange", default="NAS", help="quote exchange code: NAS, NYS, AMS")

    detail = sub.add_parser("detail", help="get current price detail")
    detail.add_argument("symbol")
    detail.add_argument("--exchange", default="NAS", help="quote exchange code: NAS, NYS, AMS")

    watch_cmd = sub.add_parser("watch", help="poll quotes repeatedly")
    watch_cmd.add_argument("symbols", nargs="+")
    watch_cmd.add_argument("--exchange", default="NAS")
    watch_cmd.add_argument("--interval", type=float, default=10.0)
    watch_cmd.add_argument("--stop-above", type=Decimal)
    watch_cmd.add_argument("--stop-below", type=Decimal)

    balance = sub.add_parser("balance", help="get overseas stock balance")
    balance.add_argument("--exchange", default="NASD", help="balance exchange code")
    balance.add_argument("--currency", default="USD")

    order = sub.add_parser("order", help="validate or place a limit order")
    order.add_argument("side", choices=["buy", "sell"])
    order.add_argument("symbol")
    order.add_argument("quantity", type=int)
    order.add_argument("limit_price")
    order.add_argument("--exchange", default="NASD", choices=["NASD", "NYSE", "AMEX"])
    order.add_argument("--order-type", default="00", help="00=limit order")
    order.add_argument("--execute", action="store_true", help="actually send the order")

    kr_quote = sub.add_parser("kr-quote", help="get a KIS domestic stock quote")
    kr_quote.add_argument("symbol", help="6-digit code or Yahoo-style .KS/.KQ symbol")
    kr_quote.add_argument("--market-division", default="J", choices=["J", "NX", "UN"])

    kr_chart = sub.add_parser("kr-chart", help="get today's KIS domestic minute chart")
    kr_chart.add_argument("symbol")
    kr_chart.add_argument("--hour", help="HHMMSS end time")
    kr_chart.add_argument("--market-division", default="J", choices=["J", "NX", "UN"])

    kr_balance = sub.add_parser("kr-balance", help="get KIS domestic stock balance")
    kr_balance.add_argument("--after-hours", default="N", choices=["N", "Y", "X"])

    kr_buyable = sub.add_parser("kr-buyable", help="check domestic cash buying power")
    kr_buyable.add_argument("symbol")
    kr_buyable.add_argument("price")
    kr_buyable.add_argument("--order-type", default="01")

    kr_executions = sub.add_parser("kr-executions", help="get domestic orders and executions")
    kr_executions.add_argument("--start-date")
    kr_executions.add_argument("--end-date")
    kr_executions.add_argument("--symbol", default="")
    kr_executions.add_argument("--execution", default="00", choices=["00", "01", "02"])

    kr_order = sub.add_parser("kr-order", help="validate or place a domestic cash order")
    kr_order.add_argument("side", choices=["buy", "sell"])
    kr_order.add_argument("symbol")
    kr_order.add_argument("quantity", type=int)
    kr_order.add_argument("limit_price", help="use 0 with a supported market-order ORD_DVSN")
    kr_order.add_argument("--order-type", default="00", help="KIS ORD_DVSN; 00=limit")
    kr_order.add_argument("--exchange", default="KRX", choices=["KRX", "NXT", "SOR"])
    kr_order.add_argument("--execute", action="store_true", help="actually send the order")

    kr_cancel = sub.add_parser("kr-cancel", help="validate or send a domestic cancel/revise request")
    kr_cancel.add_argument("order_no")
    kr_cancel.add_argument("organization_no")
    kr_cancel.add_argument("quantity", type=int)
    kr_cancel.add_argument("--price", default="0")
    kr_cancel.add_argument("--order-type", default="00")
    kr_cancel.add_argument("--exchange", default="KRX", choices=["KRX", "NXT", "SOR"])
    kr_cancel.add_argument("--revise", action="store_true")
    kr_cancel.add_argument("--partial", action="store_true")
    kr_cancel.add_argument("--execute", action="store_true")

    ui = sub.add_parser("ui", help="run local web dashboard")
    ui.add_argument("--host", default="127.0.0.1")
    ui.add_argument("--port", type=int, default=8765)
    return parser


def watch(
    client: KISClient,
    symbols: list[str],
    exchange: str,
    interval: float,
    stop_above: Decimal | None,
    stop_below: Decimal | None,
) -> None:
    running = True

    def stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    while running:
        now = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST")
        for symbol in symbols:
            quote = client.quote(symbol, exchange)
            price = quote.price
            print(f"{now} {quote.symbol:<8} {exchange:<4} price={price}")
            if price is not None and stop_above is not None and price >= stop_above:
                print(f"stop-above triggered: {quote.symbol} {price} >= {stop_above}")
                return
            if price is not None and stop_below is not None and price <= stop_below:
                print(f"stop-below triggered: {quote.symbol} {price} <= {stop_below}")
                return
        time.sleep(interval)


if __name__ == "__main__":
    raise SystemExit(main())
