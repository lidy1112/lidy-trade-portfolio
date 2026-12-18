from __future__ import annotations

import argparse
import io
import json
import os
import re
import signal
import sys
import time
import zipfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

import pg8000.dbapi
import requests

from .config import load_dotenv
from kiwoom_trader import KiwoomClient, KiwoomConfig

KST = timezone(timedelta(hours=9))
ET = ZoneInfo("America/New_York")
DEFAULT_SYMBOLS = "NVDA,AAPL,GOOGL,MSFT,AMZN,META,AVGO,TSLA,TSM,BRK-B"
TOP_GAINERS_SYMBOLS = {"TOP_GAINERS", "GAINERS", "US_GAINERS"}
LARGECAP_UNIVERSE_SIZE = 30
LARGECAP_GAINERS_SYMBOLS = {"LARGECAP_GAINERS", "TOP30_GAINERS", "MEGACAP_GAINERS"}
MARKETCAP_TOP_SYMBOLS = {"MARKETCAP_TOP30", "TOP_MARKETCAP", "MEGACAP_TOP30"}
SEMICONDUCTOR_UNIVERSE_SIZE = 30
SEMICONDUCTOR_TOP_SYMBOLS = {"SEMICONDUCTOR_TOP30", "SEMI_TOP30", "CHIP_TOP30"}
KOREA_TOP_GAINERS_SYMBOLS = {"KOREA_TOP_GAINERS30", "KR_TOP_GAINERS30", "KOSPI_KOSDAQ_GAINERS"}
DEFAULT_CUSTOM_SYMBOLS = ("JLHL", "SNXX")
SECTOR_UNIVERSE_SIZE = 30
SECTOR_GAINERS_SYMBOLS = {"SECTOR_GAINERS", "TOP_SECTOR", "HOT_SECTOR"}
SP500_SYMBOLS = {"SP500", "S&P500", "S&P_500", "SPY_HOLDINGS"}
SCREENER_SYMBOLS = TOP_GAINERS_SYMBOLS | LARGECAP_GAINERS_SYMBOLS | MARKETCAP_TOP_SYMBOLS | SEMICONDUCTOR_TOP_SYMBOLS | SECTOR_GAINERS_SYMBOLS | KOREA_TOP_GAINERS_SYMBOLS | SP500_SYMBOLS
FORCED_LARGECAP_SYMBOLS = ("QQQ", "TQQQ", "SQQQ", "SOXL", "SOXS")
US_SINGLE_STOCK_ETF_PAIRS = (
    ("TSLA", "TSLL", "TSLS", "Consumer Discretionary"),
    ("AAPL", "AAPU", "AAPD", "Technology"),
    ("AMD", "AMUU", "AMDD", "Semiconductors"),
    ("AMZN", "AMZU", "AMZD", "Consumer Discretionary"),
    ("AVGO", "AVL", "AVS", "Semiconductors"),
    ("GOOGL", "GGLL", "GGLS", "Communication Services"),
    ("META", "METU", "METD", "Communication Services"),
    ("MSFT", "MSFU", "MSFD", "Technology"),
    ("NVDA", "NVDU", "NVDD", "Semiconductors"),
    ("PLTR", "PLTU", "PLTD", "Technology"),
    ("MU", "MUU", "MUD", "Semiconductors"),
    ("NFLX", "NFXL", "NFXS", "Communication Services"),
    ("ORCL", "ORCU", "ORCS", "Technology"),
    ("TSM", "TSMX", "TSMZ", "Semiconductors"),
    ("PANW", "PALU", "PALD", "Technology"),
)
US_SINGLE_STOCK_LEVERAGED_ETFS = tuple(row[1] for row in US_SINGLE_STOCK_ETF_PAIRS)
US_SINGLE_STOCK_INVERSE_ETFS = tuple(row[2] for row in US_SINGLE_STOCK_ETF_PAIRS)
US_SINGLE_STOCK_ETF_SYMBOLS = tuple(
    symbol
    for _underlying, leveraged, inverse, _sector in US_SINGLE_STOCK_ETF_PAIRS
    for symbol in (leveraged, inverse)
)
US_SINGLE_STOCK_ETF_DETAILS = {
    symbol: {
        "name": f"Direxion Daily {underlying} {'Bull 2X' if direction == 'long' else 'Bear 1X'} ETF",
        "underlying": underlying,
        "direction": direction,
        "daily_target": 2.0 if direction == "long" else -1.0,
        "sector": sector,
        "exchange_code": "ND",
    }
    for underlying, leveraged, inverse, sector in US_SINGLE_STOCK_ETF_PAIRS
    for symbol, direction in ((leveraged, "long"), (inverse, "inverse"))
}
# User-requested watch targets are included alongside the S&P 500 universe so
# they are collected and evaluated even when they are not S&P 500 constituents.
US_ADDITIONAL_TARGET_SYMBOLS = ("AGPU", "STIM")
FORCED_US_TARGET_SYMBOLS = FORCED_LARGECAP_SYMBOLS + US_SINGLE_STOCK_ETF_SYMBOLS + US_ADDITIONAL_TARGET_SYMBOLS
# KIS WebSocket registrations are capped, so prioritize the most actively
# traded long/inverse pairs while REST collection continues for the full list.
US_SINGLE_STOCK_WS_PRIORITY_SYMBOLS = (
    "TSLL", "TSLS", "AAPU", "AAPD", "AMZU", "AMZD", "METU", "METD",
    "MSFU", "MSFD", "NVDU", "NVDD", "PLTU", "PLTD", "MUU", "MUD",
)
US_WATCH_ONLY_SYMBOLS = ("SNDQ", "SKHY:ND")
FORCED_US_EXCHANGES = {
    "QQQ": "ND",
    "TQQQ": "ND",
    "SQQQ": "ND",
    "SOXL": "NY",
    "SOXS": "NY",
    "SNDQ": "ND",
    "SKHY": "ND",
    "CBOE": "NA",
    "AGPU": "ND",
    "STIM": "ND",
    **{symbol: "ND" for symbol in US_SINGLE_STOCK_ETF_SYMBOLS},
}
KOREA_FIXED_TARGETS = (
    {"symbol": "005930.KS", "code": "005930", "exchange": "KIWOOM", "market": "KOSPI", "name": "삼성전자"},
    {"symbol": "000660.KS", "code": "000660", "exchange": "KIWOOM", "market": "KOSPI", "name": "SK하이닉스"},
    {"symbol": "005380.KS", "code": "005380", "exchange": "KIWOOM", "market": "KOSPI", "name": "현대차"},
    {"symbol": "000270.KS", "code": "000270", "exchange": "KIWOOM", "market": "KOSPI", "name": "기아"},
    {"symbol": "035420.KS", "code": "035420", "exchange": "KIWOOM", "market": "KOSPI", "name": "NAVER"},
    {"symbol": "035720.KS", "code": "035720", "exchange": "KIWOOM", "market": "KOSPI", "name": "카카오"},
    {"symbol": "207940.KS", "code": "207940", "exchange": "KIWOOM", "market": "KOSPI", "name": "삼성바이오로직스"},
    {"symbol": "373220.KS", "code": "373220", "exchange": "KIWOOM", "market": "KOSPI", "name": "LG에너지솔루션"},
    {"symbol": "012450.KS", "code": "012450", "exchange": "KIWOOM", "market": "KOSPI", "name": "한화에어로스페이스"},
    {"symbol": "329180.KS", "code": "329180", "exchange": "KIWOOM", "market": "KOSPI", "name": "HD현대중공업"},
    {"symbol": "042700.KS", "code": "042700", "exchange": "KIWOOM", "market": "KOSPI", "name": "한미반도체"},
    {"symbol": "068270.KS", "code": "068270", "exchange": "KIWOOM", "market": "KOSPI", "name": "셀트리온"},
    {"symbol": "105560.KS", "code": "105560", "exchange": "KIWOOM", "market": "KOSPI", "name": "KB금융"},
    {"symbol": "055550.KS", "code": "055550", "exchange": "KIWOOM", "market": "KOSPI", "name": "신한지주"},
    {"symbol": "005490.KS", "code": "005490", "exchange": "KIWOOM", "market": "KOSPI", "name": "POSCO홀딩스"},
    {"symbol": "006400.KS", "code": "006400", "exchange": "KIWOOM", "market": "KOSPI", "name": "삼성SDI"},
    {"symbol": "028260.KS", "code": "028260", "exchange": "KIWOOM", "market": "KOSPI", "name": "삼성물산"},
    {"symbol": "086790.KS", "code": "086790", "exchange": "KIWOOM", "market": "KOSPI", "name": "하나금융지주"},
    {"symbol": "000810.KS", "code": "000810", "exchange": "KIWOOM", "market": "KOSPI", "name": "삼성화재"},
    {"symbol": "069500.KS", "code": "069500", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX 200"},
    {"symbol": "102110.KS", "code": "102110", "exchange": "KIWOOM", "market": "KOSPI", "name": "TIGER 200"},
    {"symbol": "091160.KS", "code": "091160", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX 반도체"},
    {"symbol": "091230.KS", "code": "091230", "exchange": "KIWOOM", "market": "KOSPI", "name": "TIGER 반도체"},
    {"symbol": "395160.KS", "code": "395160", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX AI반도체TOP2플러스"},
    {"symbol": "122630.KS", "code": "122630", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX 레버리지"},
    {"symbol": "114800.KS", "code": "114800", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX 인버스"},
    {"symbol": "252670.KS", "code": "252670", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX 200선물인버스2X"},
    {"symbol": "0193W0.KS", "code": "0193W0", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX 삼성전자단일종목레버리지"},
    {"symbol": "0193T0.KS", "code": "0193T0", "exchange": "KIWOOM", "market": "KOSPI", "name": "KODEX SK하이닉스단일종목레버리지"},
    {"symbol": "0193L0.KS", "code": "0193L0", "exchange": "KIWOOM", "market": "KOSPI", "name": "PLUS 삼성전자선물단일종목인버스2X"},
    {"symbol": "0197X0.KS", "code": "0197X0", "exchange": "KIWOOM", "market": "KOSPI", "name": "SOL SK하이닉스선물단일종목인버스2X"},
)
NASDAQ_SCREENER_URL = "https://api.nasdaq.com/api/screener/stocks"
SP500_HOLDINGS_URL = "https://www.ssga.com/us/en/intermediary/etfs/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spy.xlsx"
YAHOO_SEARCH_URL = "https://query2.finance.yahoo.com/v1/finance/search"
NAVER_STOCK_UP_URL = "https://m.stock.naver.com/api/stocks/up/{market}"
UNIVERSE_CACHE_SECONDS = 240.0
SP500_CACHE_SECONDS = 6 * 60 * 60.0
KOREA_DYNAMIC_MIN_PRICE = 1000.0
KOREA_DYNAMIC_MAX_CHANGE = 15.0
KOREA_DYNAMIC_MIN_TRADE_VALUE = 1_000_000_000.0
_combined_universe_cache: tuple[float, int, int, list[dict[str, Any]], list[dict[str, Any]]] | None = None
_sp500_universe_cache: tuple[float, list[dict[str, Any]]] | None = None


@dataclass(frozen=True)
class Tick:
    ts: datetime
    symbol: str
    exchange: str
    price: Decimal
    volume: Decimal | None
    bid: Decimal | None
    ask: Decimal | None
    raw: dict[str, Any]


class YahooQuoteProvider:
    def __init__(self, timeout: float = 10.0, include_prepost: bool = True) -> None:
        self.session = requests.Session()
        self.timeout = timeout
        self.include_prepost = include_prepost

    def fetch(self, symbols: list[str]) -> list[Tick]:
        ticks = []
        for item in symbols:
            symbol, _exchange = split_collection_symbol(item)
            try:
                row = self.fetch_chart_last(symbol)
            except requests.RequestException as exc:
                status = exc.response.status_code if exc.response is not None else "network"
                print(f"collector skip symbol={symbol} status={status}", file=sys.stderr, flush=True)
                continue
            if row is None:
                continue
            ticks.append(
                Tick(
                    ts=row["ts"],
                    symbol=from_yahoo_symbol(symbol),
                    exchange="YAHOO",
                    price=Decimal(str(row["price"])),
                    volume=decimal_or_none(row.get("volume")),
                    bid=None,
                    ask=None,
                    raw=row,
                )
            )
        return ticks

    def fetch_chart_last(self, symbol: str) -> dict[str, Any] | None:
        response = self.session.get(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{to_yahoo_symbol(symbol)}",
            params={"range": "1d", "interval": "1m", "includePrePost": str(self.include_prepost).lower()},
            headers={"user-agent": "lidy-us-trader/0.1"},
            timeout=self.timeout,
        )
        response.raise_for_status()
        results = response.json().get("chart", {}).get("result") or []
        if not results:
            return None
        result = results[0]
        timestamps = result.get("timestamp") or []
        meta = result.get("meta") or {}
        quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
        closes = quote.get("close") or []
        volumes = quote.get("volume") or []
        for index in range(len(timestamps) - 1, -1, -1):
            if index < len(closes) and closes[index] is not None:
                ts = datetime.fromtimestamp(int(timestamps[index]), timezone.utc).astimezone(KST)
                return {
                    "symbol": from_yahoo_symbol(symbol),
                    "ts": ts,
                    "price": closes[index],
                    "volume": volumes[index] if index < len(volumes) else None,
                    "provider": "Yahoo Finance chart",
                    "session": market_session(int(timestamps[index]), meta),
                    "include_prepost": self.include_prepost,
                }
        return None


class KiwoomQuoteProvider:
    """Kiwoom REST quotes normalized to the existing PostgreSQL tick format."""

    def __init__(self, env_file: str = ".env.kiwoom", request_interval: float = 0.26) -> None:
        self.client = KiwoomClient(KiwoomConfig.from_env(env_file))
        self.request_interval = request_interval
        self.rate_limit_retries = 2
        self.rate_limit_retry_seconds = 0.6

    def fetch(self, symbols: list[str]) -> list[Tick]:
        ticks = []
        for index, symbol in enumerate(symbols):
            if index:
                time.sleep(self.request_interval)
            code = symbol.upper().split(".", 1)[0]
            try:
                row = self.client.domestic_quote(code)
                price = decimal_or_none(str(row.get("cur_prc") or "").lstrip("+-"))
                if price is None or price <= 0:
                    continue
                ticks.append(
                    Tick(
                        ts=datetime.now(KST),
                        symbol=symbol.upper(),
                        exchange="KIWOOM",
                        price=price,
                        volume=decimal_or_none(row.get("trde_qty")),
                        bid=decimal_or_none(str(row.get("bid_pric") or "").lstrip("+-")),
                        ask=decimal_or_none(str(row.get("sel_pric") or "").lstrip("+-")),
                        raw={**row, "provider": "Kiwoom REST API", "code": code, "session": "regular"},
                    )
                )
            except Exception as exc:
                print(f"collector skip symbol={symbol} provider=kiwoom error={exc}", file=sys.stderr, flush=True)
        return ticks


class KiwoomUSQuoteProvider:
    """Kiwoom US REST quotes with automatic exchange discovery and caching.

    A Kiwoom lookup failure must remain a missing Kiwoom quote.  Falling back to
    Yahoo here mixes providers in the live tables and can make the strategy act
    on a stale candle while the broker feed is unavailable.
    """

    def __init__(self, env_file: str = ".env.kiwoom", request_interval: float = 0.22) -> None:
        self.client = KiwoomClient(KiwoomConfig.from_env(env_file))
        self.request_interval = request_interval
        self.exchange_cache: dict[str, str] = {}
        self.unsupported_symbols: set[str] = set()
        self.yahoo_fallback = None

    def fetch(self, symbols: list[str]) -> list[Tick]:
        ticks = []
        request_count = 0
        for item in symbols:
            symbol, configured_exchange = split_collection_symbol(item)
            normalized = symbol.upper().replace("-", ".")
            unsupported_symbols = getattr(self, "unsupported_symbols", set())
            if normalized in unsupported_symbols:
                continue
            if configured_exchange:
                exchanges = [configured_exchange]
            else:
                exchanges = [self.exchange_cache[normalized]] if normalized in self.exchange_cache else ["ND", "NY", "NA"]
            row = None
            last_error: Exception | None = None
            request_symbol = normalized.replace(".", "/")
            for exchange in exchanges:
                if request_count:
                    time.sleep(self.request_interval)
                request_count += 1
                for attempt in range(getattr(self, "rate_limit_retries", 2) + 1):
                    try:
                        row = self.client.us_quote(request_symbol, exchange)
                        self.exchange_cache[normalized] = exchange
                        break
                    except Exception as exc:
                        last_error = exc
                        if "1700:" in str(exc) and attempt < getattr(self, "rate_limit_retries", 2):
                            time.sleep(getattr(self, "rate_limit_retry_seconds", 0.6) * (attempt + 1))
                            continue
                        break
                if row:
                    break
                if exchange == exchanges[-1] and last_error is not None and "1903:" not in str(last_error):
                    print(f"collector skip symbol={normalized} provider=kiwoom-us error={last_error}", file=sys.stderr, flush=True)
            if not row:
                if last_error is not None and "1903:" in str(last_error):
                    if not hasattr(self, "unsupported_symbols"):
                        self.unsupported_symbols = set()
                    self.unsupported_symbols.add(normalized)
                continue
            price = decimal_or_none(str(row.get("cur_prc") or "").lstrip("+-"))
            if price is None or price <= 0:
                continue
            ticks.append(
                Tick(
                    ts=datetime.now(KST),
                    symbol=normalized,
                    exchange="KIWOOM_US",
                    price=price,
                    volume=decimal_or_none(row.get("trde_qty") or row.get("acc_trde_qty")),
                    bid=decimal_or_none(str(row.get("bid_pric") or "").lstrip("+-")),
                    ask=decimal_or_none(str(row.get("sel_pric") or "").lstrip("+-")),
                    raw={**row, "provider": "Kiwoom REST API usa20100", "session": "regular"},
                )
            )
        return ticks


def fetch_nasdaq_screener_rows(timeout: float = 20.0, exchange: str = "") -> list[dict[str, Any]]:
    params = {"tableonly": "true", "limit": "25", "offset": "0", "download": "true"}
    if exchange:
        params["exchange"] = exchange.lower()
    response = requests.get(
        NASDAQ_SCREENER_URL,
        params=params,
        headers={
            "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            "accept": "application/json, text/plain, */*",
            "origin": "https://www.nasdaq.com",
            "referer": "https://www.nasdaq.com/market-activity/stocks/screener",
        },
        timeout=timeout,
    )
    response.raise_for_status()
    return ((response.json().get("data") or {}).get("rows") or [])


def fetch_sp500_constituents(timeout: float = 20.0, force: bool = False) -> list[dict[str, Any]]:
    """Return the current SPY/S&P 500 holdings with Kiwoom exchange codes."""
    global _sp500_universe_cache
    current = time.monotonic()
    if not force and _sp500_universe_cache and current - _sp500_universe_cache[0] < SP500_CACHE_SECONDS:
        return [dict(row) for row in _sp500_universe_cache[1]]

    try:
        response = requests.get(SP500_HOLDINGS_URL, headers={"user-agent": "Lidy Trade S&P500 universe/0.1"}, timeout=timeout)
        response.raise_for_status()
        holdings, as_of = parse_sp500_holdings_xlsx(response.content)
        if not 490 <= len(holdings) <= 520:
            raise ValueError(f"unexpected S&P 500 holding count: {len(holdings)}")
        exchange_rows = {
            "ND": fetch_nasdaq_screener_rows(timeout=timeout, exchange="nasdaq"),
            "NY": fetch_nasdaq_screener_rows(timeout=timeout, exchange="nyse"),
            "NA": fetch_nasdaq_screener_rows(timeout=timeout, exchange="amex"),
        }
        metadata: dict[str, tuple[str, dict[str, Any]]] = {}
        for exchange_code, rows in exchange_rows.items():
            for row in rows:
                symbol = normalize_screener_symbol(str(row.get("symbol") or ""))
                if symbol:
                    metadata[symbol] = (exchange_code, row)
        normalized = []
        for row in holdings:
            symbol = row["symbol"]
            exchange_code, market_row = metadata.get(symbol, ("", {}))
            exchange_code = FORCED_US_EXCHANGES.get(symbol, exchange_code)
            normalized.append(
                {
                    **row,
                    "exchange": "YAHOO",
                    "exchange_code": exchange_code,
                    "sector": market_row.get("sector") or "",
                    "industry": market_row.get("industry") or "",
                    "market_cap": parse_market_number(market_row.get("marketCap")),
                    "change_percent": parse_market_number(market_row.get("pctchange")),
                    "volume": parse_market_number(market_row.get("volume")),
                    "source": "State Street SPY daily holdings",
                    "as_of": as_of,
                }
            )
        write_sp500_cache(normalized, as_of)
    except Exception:
        normalized = read_sp500_cache()
        if not 490 <= len(normalized) <= 520:
            raise

    _sp500_universe_cache = (current, normalized)
    return [dict(row) for row in normalized]


def parse_sp500_holdings_xlsx(payload: bytes) -> tuple[list[dict[str, Any]], str]:
    namespace = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    with zipfile.ZipFile(io.BytesIO(payload)) as workbook:
        shared_strings = []
        if "xl/sharedStrings.xml" in workbook.namelist():
            root = ElementTree.fromstring(workbook.read("xl/sharedStrings.xml"))
            for item in root.findall("m:si", namespace):
                shared_strings.append("".join(node.text or "" for node in item.iter() if node.tag.endswith("}t")))
        sheet = ElementTree.fromstring(workbook.read("xl/worksheets/sheet1.xml"))

    rows: list[list[str]] = []
    for row in sheet.findall(".//m:row", namespace):
        values: dict[int, str] = {}
        for cell in row.findall("m:c", namespace):
            reference = cell.attrib.get("r", "")
            column_match = re.match(r"([A-Z]+)", reference)
            if not column_match:
                continue
            column = xlsx_column_index(column_match.group(1))
            value_node = cell.find("m:v", namespace)
            value = "" if value_node is None else str(value_node.text or "")
            if cell.attrib.get("t") == "s" and value:
                value = shared_strings[int(value)]
            values[column] = value.strip()
        if values:
            rows.append([values.get(index, "") for index in range(max(values) + 1)])

    as_of = ""
    header_index = -1
    for index, row in enumerate(rows):
        if len(row) > 1 and row[0] == "Holdings:":
            as_of = row[1].removeprefix("As of ").strip()
        if len(row) > 1 and row[0] == "Name" and row[1] == "Ticker":
            header_index = index
            break
    if header_index < 0:
        raise ValueError("S&P 500 holdings header was not found")

    holdings = []
    for row in rows[header_index + 1 :]:
        if len(row) < 8:
            continue
        name, ticker, identifier, _sedol, weight, _sector, _shares, currency = row[:8]
        symbol = normalize_screener_symbol(ticker)
        if currency != "USD" or not re.fullmatch(r"[A-Z]+(?:\.[A-Z]+)?", symbol):
            continue
        holdings.append(
            {
                "symbol": symbol,
                "name": name,
                "identifier": identifier,
                "weight": parse_market_number(weight),
            }
        )
    return holdings, as_of


def xlsx_column_index(label: str) -> int:
    result = 0
    for character in label:
        result = result * 26 + ord(character) - ord("A") + 1
    return result - 1


def sp500_cache_path() -> Path:
    return Path(os.getenv("SP500_UNIVERSE_FILE", "sp500_universe.json"))


def write_sp500_cache(rows: list[dict[str, Any]], as_of: str) -> None:
    target = sp500_cache_path()
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(target.suffix + f".{os.getpid()}.tmp")
    temporary.write_text(
        json.dumps({"updated_at": now_kst_iso(), "as_of": as_of, "symbols": rows}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    temporary.replace(target)


def read_sp500_cache() -> list[dict[str, Any]]:
    try:
        payload = json.loads(sp500_cache_path().read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return []
    rows = payload.get("symbols") if isinstance(payload, dict) else []
    return [dict(row) for row in rows if isinstance(row, dict) and row.get("symbol")]


def fetch_us_top_gainers(limit: int = 10, timeout: float = 20.0) -> list[dict[str, Any]]:
    rows = fetch_nasdaq_screener_rows(timeout=timeout)
    ranked = sorted((row for row in rows if is_tradable_gainer(row)), key=lambda row: parse_market_number(row.get("pctchange")) or -999999, reverse=True)
    return screener_payload(ranked[:limit], "Nasdaq screener")


def _korea_universe_float(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default
    return value if value >= 0 else default


def _korea_universe_int(name: str, default: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default
    return max(0, value)


def filter_korea_momentum_rows(rows: list[dict[str, Any]], limit: int = 30) -> list[dict[str, Any]]:
    """Keep liquid, non-extended Korean momentum candidates in both markets.

    Kiwoom's top-gainer response is a point-in-time ranking, so it can contain
    low-priced or already-limit-up names that are unsuitable for an automated
    entry.  The fixed core/ETF/hedge universe remains collected separately;
    this function only controls the rotating momentum sleeve.
    """
    requested = max(1, int(limit))
    min_price = _korea_universe_float("PAPER_KR_DYNAMIC_MIN_PRICE", KOREA_DYNAMIC_MIN_PRICE)
    max_change = _korea_universe_float("PAPER_KR_DYNAMIC_MAX_CHANGE", KOREA_DYNAMIC_MAX_CHANGE)
    min_trade_value = _korea_universe_float(
        "PAPER_KR_DYNAMIC_MIN_TRADE_VALUE",
        KOREA_DYNAMIC_MIN_TRADE_VALUE,
    )
    eligible: list[dict[str, Any]] = []
    for row in rows:
        price = parse_market_number(row.get("last"))
        change = parse_market_number(row.get("change_percent"))
        volume = parse_market_number(row.get("volume"))
        symbol = str(row.get("symbol") or "").upper()
        if not symbol or price is None or change is None:
            continue
        if price < min_price or change <= 0 or change > max_change:
            continue
        # A missing volume is retained for compatibility with older bridge
        # payloads; when supplied, enforce a minimum current turnover.
        if volume is not None and volume > 0 and price * volume < min_trade_value:
            continue
        halt_values = (
            row.get("trde_stop_yn"),
            row.get("trading_halt"),
            row.get("is_trading_halt"),
        )
        if any(str(value or "").strip().upper() in {"Y", "YES", "TRUE", "1"} for value in halt_values):
            continue
        eligible.append(dict(row))

    by_market: dict[str, list[dict[str, Any]]] = {"KOSPI": [], "KOSDAQ": []}
    for row in sorted(eligible, key=lambda item: float(item.get("change_percent") or -999999), reverse=True):
        by_market.setdefault(str(row.get("market") or "").upper(), []).append(row)
    kospi_cap = _korea_universe_int("PAPER_KR_DYNAMIC_KOSPI_LIMIT", 20)
    kosdaq_cap = _korea_universe_int("PAPER_KR_DYNAMIC_KOSDAQ_LIMIT", 10)
    kospi_target = min(kospi_cap, max(1, int(round(requested * 0.67))))
    kosdaq_target = min(kosdaq_cap, max(0, requested - kospi_target))
    selected = by_market.get("KOSPI", [])[:kospi_target] + by_market.get("KOSDAQ", [])[:kosdaq_target]
    selected_symbols = {str(row.get("symbol") or "").upper() for row in selected}
    # Fill any unused capacity from the other market while respecting its cap.
    for row in sorted(eligible, key=lambda item: float(item.get("change_percent") or -999999), reverse=True):
        symbol = str(row.get("symbol") or "").upper()
        if symbol in selected_symbols or len(selected) >= requested:
            continue
        market = str(row.get("market") or "").upper()
        market_count = sum(1 for item in selected if str(item.get("market") or "").upper() == market)
        cap = kospi_cap if market == "KOSPI" else kosdaq_cap
        if market_count >= cap:
            continue
        selected.append(row)
        selected_symbols.add(symbol)
    return sorted(selected, key=lambda item: float(item.get("change_percent") or -999999), reverse=True)[:requested]


def fetch_korea_top_gainers(limit: int = 30, timeout: float = 20.0) -> list[dict[str, Any]]:
    del timeout  # Kept for compatibility with existing callers.
    client = KiwoomClient(KiwoomConfig.from_env(os.getenv("KIWOOM_ENV_FILE", ".env.kiwoom")))
    rows = []
    for market, market_code, suffix in (("KOSPI", "001", ".KS"), ("KOSDAQ", "101", ".KQ")):
        response = client.domestic_top_gainers(market_code)
        for row in response.get("pred_pre_flu_rt_upper") or []:
            code = str(row.get("stk_cd") or "").replace("_AL", "").replace("_NX", "").strip()
            change = parse_market_number(row.get("flu_rt"))
            price = parse_market_number(str(row.get("cur_prc") or "").lstrip("+-"))
            if not code or change is None or price is None:
                continue
            rows.append(
                {
                    "symbol": f"{code}{suffix}",
                    "code": code,
                    "exchange": "KIWOOM",
                    "market": market,
                    "name": row.get("stk_nm") or code,
                    "last": price,
                    "change_percent": change,
                    "volume": parse_market_number(row.get("now_trde_qty")),
                    "market_cap": None,
                    "source": "Kiwoom REST API ka10027",
                }
            )
    return filter_korea_momentum_rows(rows, limit=limit)


def fetch_largecap_top_gainers(limit: int = 10, universe_size: int = LARGECAP_UNIVERSE_SIZE, timeout: float = 20.0) -> list[dict[str, Any]]:
    rows = [row for row in fetch_nasdaq_screener_rows(timeout=timeout) if is_tradable_gainer(row) and parse_market_number(row.get("marketCap"))]
    top_by_market_cap = sorted(rows, key=lambda row: parse_market_number(row.get("marketCap")) or 0, reverse=True)[:universe_size]
    ranked = sorted(top_by_market_cap, key=lambda row: parse_market_number(row.get("pctchange")) or -999999, reverse=True)
    return screener_payload(ranked[:limit], f"Nasdaq screener market-cap top {universe_size}")


def fetch_top_market_cap_symbols(limit: int = LARGECAP_UNIVERSE_SIZE, timeout: float = 20.0) -> list[dict[str, Any]]:
    rows = [
        row
        for row in fetch_nasdaq_screener_rows(timeout=timeout)
        if is_tradable_gainer(row) and parse_market_number(row.get("marketCap")) is not None
    ]
    top_by_market_cap = sorted(rows, key=lambda row: parse_market_number(row.get("marketCap")) or 0, reverse=True)[:limit]
    return screener_payload(top_by_market_cap, f"Nasdaq screener market-cap top {limit}")


def fetch_top_semiconductor_symbols(limit: int = SEMICONDUCTOR_UNIVERSE_SIZE, timeout: float = 20.0) -> list[dict[str, Any]]:
    rows = [
        row
        for row in fetch_nasdaq_screener_rows(timeout=timeout)
        if is_tradable_gainer(row)
        and parse_market_number(row.get("marketCap")) is not None
        and screener_group(row) == "Semiconductors"
    ]
    top_by_market_cap = sorted(rows, key=lambda row: parse_market_number(row.get("marketCap")) or 0, reverse=True)[:limit]
    payload = screener_payload(top_by_market_cap, f"Nasdaq semiconductor market-cap top {limit}")
    for row in payload:
        row["sector_group"] = "Semiconductors"
    return payload


def fetch_marketcap_semiconductor_symbols(
    market_limit: int = LARGECAP_UNIVERSE_SIZE,
    semiconductor_limit: int = SEMICONDUCTOR_UNIVERSE_SIZE,
    timeout: float = 20.0,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    global _combined_universe_cache
    current = time.monotonic()
    cached = _combined_universe_cache
    if cached and current - cached[0] < UNIVERSE_CACHE_SECONDS and cached[1:3] == (market_limit, semiconductor_limit):
        return cached[3], cached[4]

    rows = [
        row
        for row in fetch_nasdaq_screener_rows(timeout=timeout)
        if is_tradable_gainer(row) and parse_market_number(row.get("marketCap")) is not None
    ]
    market_rows = sorted(rows, key=lambda row: parse_market_number(row.get("marketCap")) or 0, reverse=True)[:market_limit]
    semiconductor_rows = sorted(
        (row for row in rows if screener_group(row) == "Semiconductors"),
        key=lambda row: parse_market_number(row.get("marketCap")) or 0,
        reverse=True,
    )[:semiconductor_limit]
    market_payload = screener_payload(market_rows, f"Nasdaq screener market-cap top {market_limit}")
    semiconductor_payload = screener_payload(
        semiconductor_rows,
        f"Nasdaq semiconductor market-cap top {semiconductor_limit}",
    )
    for row in semiconductor_payload:
        row["sector_group"] = "Semiconductors"
    _combined_universe_cache = (current, market_limit, semiconductor_limit, market_payload, semiconductor_payload)
    return market_payload, semiconductor_payload


def fetch_top_sector_symbols(universe_size: int = SECTOR_UNIVERSE_SIZE, timeout: float = 20.0) -> list[dict[str, Any]]:
    rows = [
        row
        for row in fetch_nasdaq_screener_rows(timeout=timeout)
        if is_tradable_gainer(row) and parse_market_number(row.get("marketCap")) is not None
    ]
    groups: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        groups.setdefault(screener_group(row), []).append(row)
    ranked_groups = sorted(
        (
            {
                "name": group,
                "rows": group_rows,
                "avg_change": sum(parse_market_number(row.get("pctchange")) or 0 for row in group_rows) / len(group_rows),
                "count": len(group_rows),
            }
            for group, group_rows in groups.items()
            if len(group_rows) >= 10
        ),
        key=lambda row: row["avg_change"],
        reverse=True,
    )
    if not ranked_groups:
        return []
    top_group = ranked_groups[0]
    top_by_market_cap = sorted(top_group["rows"], key=lambda row: parse_market_number(row.get("marketCap")) or 0, reverse=True)[:universe_size]
    payload = screener_payload(top_by_market_cap, f"Nasdaq top sector {top_group['name']} market-cap top {universe_size}")
    for row in payload:
        row["sector_group"] = top_group["name"]
        row["sector_change_percent"] = top_group["avg_change"]
        row["sector_count"] = top_group["count"]
    return payload


def screener_payload(rows: list[dict[str, Any]], source: str) -> list[dict[str, Any]]:
    return [
        {
            "symbol": normalize_screener_symbol(row["symbol"]),
            "exchange": "YAHOO",
            "name": row.get("name"),
            "last": parse_market_number(row.get("lastsale")),
            "change_percent": parse_market_number(row.get("pctchange")),
            "volume": parse_market_number(row.get("volume")),
            "market_cap": parse_market_number(row.get("marketCap")),
            "sector": row.get("sector"),
            "industry": row.get("industry"),
            "source": source,
        }
        for row in rows
    ]


def resolve_collection_symbols(symbols: list[str], limit: int = 10) -> list[str]:
    if len(symbols) == 1 and symbols[0].upper() in KOREA_TOP_GAINERS_SYMBOLS:
        return unique_symbols([row["symbol"] for row in fetch_korea_top_gainers(limit=30)] + [row["symbol"] for row in KOREA_FIXED_TARGETS])
    if len(symbols) == 1 and symbols[0].upper() in TOP_GAINERS_SYMBOLS:
        return [row["symbol"] for row in fetch_us_top_gainers(limit=limit)]
    if len(symbols) == 1 and symbols[0].upper() in LARGECAP_GAINERS_SYMBOLS:
        return unique_symbols([row["symbol"] for row in fetch_largecap_top_gainers(limit=limit)] + list(FORCED_US_TARGET_SYMBOLS))
    if len(symbols) == 1 and symbols[0].upper() in MARKETCAP_TOP_SYMBOLS:
        market_cap, semiconductors = fetch_marketcap_semiconductor_symbols()
        return unique_symbols([row["symbol"] for row in market_cap + semiconductors] + list(FORCED_US_TARGET_SYMBOLS) + read_custom_symbols())
    if len(symbols) == 1 and symbols[0].upper() in SP500_SYMBOLS:
        rows = fetch_sp500_constituents()
        sp500 = [f"{row['symbol']}:{row['exchange_code']}" if row.get("exchange_code") else row["symbol"] for row in rows]
        directional = [f"{symbol}:{FORCED_US_EXCHANGES[symbol]}" for symbol in FORCED_US_TARGET_SYMBOLS]
        return unique_symbols(sp500 + directional + list(US_WATCH_ONLY_SYMBOLS))
    if len(symbols) == 1 and symbols[0].upper() in SEMICONDUCTOR_TOP_SYMBOLS:
        return unique_symbols([row["symbol"] for row in fetch_top_semiconductor_symbols(limit=SEMICONDUCTOR_UNIVERSE_SIZE)])
    if len(symbols) == 1 and symbols[0].upper() in SECTOR_GAINERS_SYMBOLS:
        return unique_symbols([row["symbol"] for row in fetch_top_sector_symbols(universe_size=SECTOR_UNIVERSE_SIZE)])
    return symbols


def custom_symbols_path() -> Path:
    return Path(os.getenv("CUSTOM_SYMBOLS_FILE", "custom_symbols.json"))


def read_custom_symbols() -> list[str]:
    return [row["symbol"] for row in read_custom_symbol_details()]


def read_custom_symbol_details() -> list[dict[str, str]]:
    path = custom_symbols_path()
    if not path.exists():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    if isinstance(raw, dict):
        raw_symbols = raw.get("symbols", [])
    else:
        raw_symbols = raw
    if not isinstance(raw_symbols, list):
        return []
    details = []
    seen = set()
    changed = False
    default_expiry = custom_symbol_expiry()
    for item in raw_symbols:
        if isinstance(item, dict):
            symbol = normalize_user_symbol(str(item.get("symbol", "")))
            name = str(item.get("name") or "").strip()
            added_at = str(item.get("added_at") or "").strip()
            expires_at = str(item.get("expires_at") or "").strip()
        else:
            symbol = normalize_user_symbol(str(item))
            name = ""
            added_at = ""
            expires_at = ""
        if not expires_at:
            expires_at = default_expiry
            changed = True
        if custom_symbol_expired(expires_at):
            changed = True
            continue
        if symbol and symbol not in seen:
            seen.add(symbol)
            details.append({"symbol": symbol, "name": name, "added_at": added_at, "expires_at": expires_at})
    if changed:
        write_custom_symbol_details(details)
    return details


def write_custom_symbols(symbols: list[str]) -> list[str]:
    existing = {row["symbol"]: row for row in read_custom_symbol_details()}
    normalized = unique_symbols([normalize_user_symbol(symbol) for symbol in symbols])
    write_custom_symbol_details(
        [
            {
                "symbol": symbol,
                "name": existing.get(symbol, {}).get("name", ""),
                "added_at": existing.get(symbol, {}).get("added_at", ""),
                "expires_at": existing.get(symbol, {}).get("expires_at", ""),
            }
            for symbol in normalized
        ]
    )
    return normalized


def write_custom_symbol_details(details: list[dict[str, str]]) -> list[dict[str, str]]:
    normalized = []
    seen = set()
    default_expiry = custom_symbol_expiry()
    for row in details:
        symbol = normalize_user_symbol(str(row.get("symbol", "")))
        if not symbol or symbol in seen:
            continue
        seen.add(symbol)
        normalized.append(
            {
                "symbol": symbol,
                "name": str(row.get("name") or "").strip(),
                "added_at": str(row.get("added_at") or now_kst_iso()).strip(),
                "expires_at": str(row.get("expires_at") or default_expiry).strip(),
            }
        )
    path = custom_symbols_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"symbols": normalized}, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return normalized


def now_kst_iso() -> str:
    return datetime.now(KST).isoformat()


def custom_symbol_expiry(reference: datetime | None = None) -> str:
    ref = reference or datetime.now(KST)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=KST)
    et_now = ref.astimezone(ET)
    expiry = et_now.replace(hour=20, minute=0, second=0, microsecond=0)
    if et_now >= expiry:
        expiry = next_weekday_close(et_now + timedelta(days=1))
    return expiry.astimezone(KST).isoformat()


def next_weekday_close(et_day: datetime) -> datetime:
    expiry = et_day.replace(hour=20, minute=0, second=0, microsecond=0)
    while expiry.weekday() >= 5:
        expiry += timedelta(days=1)
    return expiry


def custom_symbol_expired(expires_at: str, reference: datetime | None = None) -> bool:
    try:
        expiry = datetime.fromisoformat(expires_at)
    except ValueError:
        return True
    if expiry.tzinfo is None:
        expiry = expiry.replace(tzinfo=KST)
    ref = reference or datetime.now(KST)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=KST)
    return ref.astimezone(KST) >= expiry.astimezone(KST)


def normalize_user_symbol(symbol: str) -> str:
    return symbol.strip().upper().replace("-", ".")


def fetch_symbol_name(symbol: str, timeout: float = 10.0) -> str:
    normalized = normalize_user_symbol(symbol)
    if not normalized:
        return ""
    try:
        rows = fetch_nasdaq_screener_rows(timeout=timeout)
        for row in rows:
            if normalize_user_symbol(str(row.get("symbol") or "")) == normalized:
                return str(row.get("name") or "").strip()
    except Exception:
        pass
    try:
        response = requests.get(
            YAHOO_SEARCH_URL,
            params={"q": normalized, "quotesCount": 8, "newsCount": 0},
            headers={"user-agent": "lidy-us-trader/0.1"},
            timeout=timeout,
        )
        response.raise_for_status()
        for quote in response.json().get("quotes") or []:
            if normalize_user_symbol(str(quote.get("symbol") or "")) == normalized:
                return str(quote.get("longname") or quote.get("shortname") or "").strip()
    except Exception:
        pass
    return ""


def fetch_korea_symbol_name(symbol: str, timeout: float = 5.0) -> str:
    code = symbol.strip().upper().split(".", 1)[0]
    if len(code) != 6 or not code.isalnum():
        return ""
    response = requests.get(
        f"https://m.stock.naver.com/api/stock/{code}/basic",
        headers={"user-agent": "Mozilla/5.0"},
        timeout=timeout,
    )
    response.raise_for_status()
    return str(response.json().get("stockName") or "").strip()


def unique_symbols(symbols: list[str]) -> list[str]:
    seen = set()
    unique = []
    for symbol in symbols:
        normalized = symbol.strip().upper()
        if normalized and normalized not in seen:
            seen.add(normalized)
            unique.append(normalized)
    return unique


def split_collection_symbol(item: str) -> tuple[str, str]:
    normalized = item.strip().upper()
    if ":" not in normalized:
        return normalized, ""
    symbol, exchange = normalized.rsplit(":", 1)
    return symbol.replace("-", "."), exchange if exchange in {"ND", "NY", "NA"} else ""


def is_top_gainers_mode(symbols: list[str]) -> bool:
    return len(symbols) == 1 and symbols[0].upper() in SCREENER_SYMBOLS


def is_tradable_gainer(row: dict[str, Any]) -> bool:
    symbol = str(row.get("symbol") or "").upper().strip()
    name = str(row.get("name") or "").lower()
    price = parse_market_number(row.get("lastsale"))
    pct = parse_market_number(row.get("pctchange"))
    volume = parse_market_number(row.get("volume")) or 0
    if not symbol or pct is None or price is None:
        return False
    if price < 1 or volume < 100_000:
        return False
    if any(mark in symbol for mark in ("^", "/")):
        return False
    if re.search(r"(W|WS|WT|WSA|WSB|R|U)$", symbol):
        return False
    blocked_terms = ("warrant", "right", "unit", "preferred", "depositary share", "note due", " etn")
    return not any(term in name for term in blocked_terms)


def screener_group(row: dict[str, Any]) -> str:
    sector = str(row.get("sector") or "Unknown").strip() or "Unknown"
    industry = str(row.get("industry") or "").lower()
    if "semiconductor" in industry:
        return "Semiconductors"
    return sector


def parse_market_number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        cleaned = re.sub(r"[^0-9.\-]", "", str(value))
        if not cleaned:
            return None
        return float(cleaned)
    except ValueError:
        return None


def normalize_screener_symbol(symbol: str) -> str:
    return symbol.upper().replace("/", ".")


class PostgresSink:
    def __init__(self, database_url: str) -> None:
        parsed = urlparse(database_url)
        self.conn = pg8000.dbapi.connect(
            user=parsed.username,
            password=parsed.password,
            host=parsed.hostname,
            port=parsed.port or 5432,
            database=parsed.path.lstrip("/"),
        )
        self.conn.autocommit = True

    def close(self) -> None:
        self.conn.close()

    def ensure_read_indexes(self) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_ticks_symbol_ts_desc "
                "ON ticks(symbol, ts DESC)"
            )
            cur.execute(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_bars_1m_symbol_bucket_desc "
                "ON bars_1m(symbol, bucket DESC)"
            )
        finally:
            cur.close()

    def insert_ticks(self, ticks: list[Tick], *, accumulate_bar_volume: bool = False) -> None:
        if not ticks:
            return
        # Real-time collectors hand us batches.  Keep every statement in one
        # transaction so PostgreSQL does not fsync twice for every individual
        # tick (ticks + bars_1m).
        batched_transaction = len(ticks) > 1 and bool(self.conn.autocommit)
        if batched_transaction:
            self.conn.autocommit = False
        cur = self.conn.cursor()
        try:
            # A single VALUES statement avoids hundreds of Python/DB round
            # trips.  Keep the last payload when an exact tick key repeats.
            unique_ticks: dict[tuple[Any, str, str], Tick] = {}
            for tick in ticks:
                unique_ticks[(tick.ts, tick.symbol, tick.exchange)] = tick
            tick_rows = list(unique_ticks.values())
            tick_placeholders = ", ".join(
                ["(%s, %s, %s, %s, %s, %s, %s, %s::jsonb)"] * len(tick_rows)
            )
            tick_parameters: list[Any] = []
            for tick in tick_rows:
                tick_parameters.extend(
                    (
                        tick.ts,
                        tick.symbol,
                        tick.exchange,
                        tick.price,
                        tick.volume,
                        tick.bid,
                        tick.ask,
                        json.dumps(tick.raw, default=str),
                    )
                )
            cur.execute(
                f"""
                INSERT INTO ticks (ts, symbol, exchange, price, volume, bid, ask, raw)
                VALUES {tick_placeholders}
                ON CONFLICT (ts, symbol, exchange) DO UPDATE
                SET price = EXCLUDED.price,
                    volume = EXCLUDED.volume,
                    bid = EXCLUDED.bid,
                    ask = EXCLUDED.ask,
                    raw = EXCLUDED.raw
                """,
                tuple(tick_parameters),
            )

            # Collapse all ticks in the same minute to one bar row.  This is
            # required because PostgreSQL cannot update the same conflict key
            # twice within one INSERT statement.
            bars: dict[tuple[Any, str, str], dict[str, Any]] = {}
            for tick in ticks:
                key = (tick.ts.replace(second=0, microsecond=0), tick.symbol, tick.exchange)
                bar = bars.get(key)
                if bar is None:
                    bars[key] = {
                        "open": tick.price,
                        "high": tick.price,
                        "low": tick.price,
                        "close": tick.price,
                        "volume": tick.volume,
                    }
                    continue
                bar["high"] = max(bar["high"], tick.price)
                bar["low"] = min(bar["low"], tick.price)
                bar["close"] = tick.price
                if accumulate_bar_volume:
                    if tick.volume is not None:
                        bar["volume"] = (bar["volume"] or Decimal("0")) + tick.volume
                elif tick.volume is not None:
                    bar["volume"] = tick.volume
            bar_placeholders = ", ".join(["(%s, %s, %s, %s, %s, %s, %s, %s)"] * len(bars))
            bar_parameters: list[Any] = []
            for (bucket, symbol, exchange), bar in bars.items():
                bar_parameters.extend(
                    (
                        bucket,
                        symbol,
                        exchange,
                        bar["open"],
                        bar["high"],
                        bar["low"],
                        bar["close"],
                        bar["volume"],
                    )
                )
            volume_update = (
                "COALESCE(bars_1m.volume, 0) + COALESCE(EXCLUDED.volume, 0)"
                if accumulate_bar_volume
                else "COALESCE(EXCLUDED.volume, bars_1m.volume)"
            )
            cur.execute(
                f"""
                INSERT INTO bars_1m (bucket, symbol, exchange, open, high, low, close, volume)
                VALUES {bar_placeholders}
                ON CONFLICT (bucket, symbol, exchange) DO UPDATE
                SET high = GREATEST(bars_1m.high, EXCLUDED.high),
                    low = LEAST(bars_1m.low, EXCLUDED.low),
                    close = EXCLUDED.close,
                    volume = {volume_update}
                """,
                tuple(bar_parameters),
            )
            if batched_transaction:
                self.conn.commit()
        except Exception:
            if batched_transaction:
                self.conn.rollback()
            raise
        finally:
            cur.close()
            if batched_transaction:
                self.conn.autocommit = True

    def latest_ticks(self, symbols: list[str] | None = None) -> list[dict[str, Any]]:
        cur = self.conn.cursor()
        try:
            if symbols:
                cur.execute(
                    """
                    WITH requested(symbol) AS (SELECT unnest(%s::text[]))
                    SELECT t.symbol, t.exchange, t.price, t.volume, t.bid, t.ask, t.ts, t.raw->>'session',
                           COALESCE(NULLIF(t.raw->>'stk_nm', ''), NULLIF(t.raw->>'name', ''))
                    FROM requested r
                    CROSS JOIN LATERAL (
                        SELECT symbol, exchange, price, volume, bid, ask, ts, raw
                        FROM ticks
                        WHERE symbol = r.symbol
                        ORDER BY ts DESC
                        LIMIT 1
                    ) t
                    ORDER BY t.symbol
                    """,
                    (symbols,),
                )
            else:
                cur.execute(
                    """
                    SELECT DISTINCT ON (symbol) symbol, exchange, price, volume, bid, ask, ts, raw->>'session',
                           COALESCE(NULLIF(raw->>'stk_nm', ''), NULLIF(raw->>'name', ''))
                    FROM ticks
                    ORDER BY symbol, ts DESC
                    """
                )
            return [tick_row(row) for row in cur.fetchall()]
        finally:
            cur.close()

    def bars(self, symbol: str, limit: int = 480) -> list[dict[str, Any]]:
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                SELECT bucket, symbol, exchange, open, high, low, close, volume
                FROM bars_1m
                WHERE symbol = %s
                ORDER BY bucket DESC
                LIMIT %s
                """,
                (symbol.upper(), limit),
            )
            rows = list(cur.fetchall())
            rows.reverse()
            return [bar_row(row) for row in rows]
        finally:
            cur.close()

    def bars_many(self, symbols: list[str], limit: int = 480) -> dict[str, list[dict[str, Any]]]:
        normalized = list(dict.fromkeys(symbol.upper() for symbol in symbols if symbol))
        if not normalized:
            return {}
        cur = self.conn.cursor()
        try:
            cur.execute(
                """
                WITH requested(symbol) AS (SELECT unnest(%s::text[]))
                SELECT b.bucket, b.symbol, b.exchange, b.open, b.high, b.low, b.close, b.volume
                FROM requested r
                CROSS JOIN LATERAL (
                    SELECT bucket, symbol, exchange, open, high, low, close, volume
                    FROM bars_1m
                    WHERE symbol = r.symbol
                    ORDER BY bucket DESC
                    LIMIT %s
                ) b
                ORDER BY b.symbol, b.bucket
                """,
                (normalized, limit),
            )
            result = {symbol: [] for symbol in normalized}
            for row in cur.fetchall():
                result.setdefault(str(row[1]), []).append(bar_row(row))
            return result
        finally:
            cur.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect target stock quotes into PostgreSQL.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--database-url", default="")
    parser.add_argument("--symbols", default=DEFAULT_SYMBOLS, help="comma list, SP500, TOP_GAINERS, LARGECAP_GAINERS, MARKETCAP_TOP30, SEMICONDUCTOR_TOP30, KOREA_TOP_GAINERS30, or SECTOR_GAINERS")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--top-gainers-limit", type=int, default=10)
    parser.add_argument("--universe-refresh", type=float, default=300.0)
    parser.add_argument("--provider", choices=["auto", "yahoo", "kiwoom"], default="auto")
    parser.add_argument("--kiwoom-env-file", default=".env.kiwoom")
    parser.add_argument("--regular-only", action="store_true", help="exclude pre-market and after-hours candles")
    args = parser.parse_args(argv)

    load_dotenv(args.env_file)
    database_url = args.database_url or os.getenv("DATABASE_URL", "")
    if not database_url:
        print("error: DATABASE_URL is required", file=sys.stderr)
        return 2

    configured_symbols = [symbol.strip().upper() for symbol in args.symbols.replace(" ", ",").split(",") if symbol.strip()]
    if not configured_symbols:
        print("error: at least one symbol is required", file=sys.stderr)
        return 2
    dynamic_universe = is_top_gainers_mode(configured_symbols)
    symbols = resolve_collection_symbols(configured_symbols, limit=args.top_gainers_limit)

    korea_mode = len(configured_symbols) == 1 and configured_symbols[0] in KOREA_TOP_GAINERS_SYMBOLS
    provider_name = "kiwoom" if args.provider == "auto" and korea_mode else ("yahoo" if args.provider == "auto" else args.provider)
    if provider_name == "kiwoom":
        os.environ["KIWOOM_ENV_FILE"] = args.kiwoom_env_file
        provider = KiwoomQuoteProvider(args.kiwoom_env_file) if korea_mode else KiwoomUSQuoteProvider(args.kiwoom_env_file)
    else:
        provider = YahooQuoteProvider(include_prepost=not args.regular_only)
    sink = PostgresSink(database_url)
    running = True
    last_universe_refresh = time.monotonic()

    def stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    session_mode = "regular" if args.regular_only else "regular+prepost"
    universe = "top-gainers" if dynamic_universe else "fixed"
    print(f"collector started provider={provider_name} session={session_mode} universe={universe} symbols={len(symbols)} interval={args.interval}s")
    try:
        while running:
            try:
                if dynamic_universe and time.monotonic() - last_universe_refresh >= max(args.universe_refresh, args.interval):
                    symbols = resolve_collection_symbols(configured_symbols, limit=args.top_gainers_limit)
                    last_universe_refresh = time.monotonic()
                    print(f"{datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S KST')} universe_symbols={len(symbols)}", flush=True)
                ticks = provider.fetch(symbols)
                sink.insert_ticks(ticks)
                now = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST")
                latest = ", ".join(f"{tick.symbol}={tick.price}" for tick in ticks[:4])
                suffix = " ..." if len(ticks) > 4 else ""
                print(f"{now} saved={len(ticks)} {latest}{suffix}", flush=True)
            except Exception as exc:
                print(f"collector error: {exc}", file=sys.stderr, flush=True)
            time.sleep(max(args.interval, 1.0))
    finally:
        sink.close()
        print("collector stopped")
    return 0


def decimal_or_none(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None


def to_yahoo_symbol(symbol: str) -> str:
    normalized = symbol.upper()
    if normalized.endswith((".KS", ".KQ")):
        return normalized
    return normalized.replace(".", "-")


def from_yahoo_symbol(symbol: str) -> str:
    if symbol.upper().endswith((".KS", ".KQ")):
        return symbol.upper()
    if symbol.upper() == "BRK-B":
        return "BRK.B"
    return symbol.upper()


def market_session(timestamp: int, meta: dict[str, Any]) -> str:
    current_period = meta.get("currentTradingPeriod") or {}
    for name in ("pre", "regular", "post"):
        period = current_period.get(name) or {}
        start = period.get("start")
        end = period.get("end")
        if start is not None and end is not None and int(start) <= timestamp < int(end):
            return name
    return "unknown"


def tick_row(row: list[Any]) -> dict[str, Any]:
    return {
        "symbol": row[0],
        "exchange": row[1],
        "price": float(row[2]),
        "volume": float(row[3]) if row[3] is not None else None,
        "bid": float(row[4]) if row[4] is not None else None,
        "ask": float(row[5]) if row[5] is not None else None,
        "time": row[6].isoformat(),
        "session": row[7] if len(row) > 7 else None,
        "name": row[8] if len(row) > 8 else None,
    }


def bar_row(row: list[Any]) -> dict[str, Any]:
    return {
        "time": row[0].isoformat(),
        "symbol": row[1],
        "exchange": row[2],
        "open": float(row[3]),
        "high": float(row[4]),
        "low": float(row[5]),
        "price": float(row[6]),
        "close": float(row[6]),
        "volume": float(row[7]) if row[7] is not None else None,
    }


if __name__ == "__main__":
    raise SystemExit(main())
