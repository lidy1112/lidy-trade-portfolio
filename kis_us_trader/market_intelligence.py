from __future__ import annotations

import html
import json
import os
import re
import threading
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Iterable
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

import requests

from .collector import US_SINGLE_STOCK_INVERSE_ETFS


KST = timezone(timedelta(hours=9))
ET = ZoneInfo("America/New_York")
DEFAULT_REFRESH_SECONDS = 300
DEFAULT_CACHE_FILE = "market_intelligence.json"
SEC_FEED_URL = "https://www.sec.gov/cgi-bin/browse-edgar"
BLS_CALENDAR_URL = "https://www.bls.gov/schedule/news_release/bls.ics"
BEA_CALENDAR_URL = "https://www.bea.gov/news/schedule"
FOMC_CALENDAR_URL = "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"
BENZINGA_NEWS_URL = "https://api.benzinga.com/api/v2/news"
OPENDART_LIST_URL = "https://opendart.fss.or.kr/api/list.json"

DART_HIGH_RISK_TERMS = (
    "부도발생",
    "회생절차",
    "파산신청",
    "횡령",
    "배임",
    "영업정지",
    "감자결정",
    "유상증자결정",
    "전환사채권발행결정",
    "신주인수권부사채권발행결정",
    "감사의견거절",
    "상장폐지",
)
DART_CAUTION_TERMS = (
    "소송등의제기",
    "최대주주변경",
    "담보제공결정",
    "타법인주식및출자증권취득결정",
    "불성실공시",
)
DART_POSITIVE_TERMS = (
    "단일판매ㆍ공급계약체결",
    "단일판매·공급계약체결",
    "자기주식취득결정",
    "무상증자결정",
    "현금ㆍ현물배당결정",
    "현금·현물배당결정",
)

POSITIVE_TERMS = {
    "beat",
    "beats",
    "upgrade",
    "upgrades",
    "raises guidance",
    "record revenue",
    "approval",
    "approved",
    "surge",
    "strong demand",
    "buyback",
}
NEGATIVE_TERMS = {
    "miss",
    "misses",
    "downgrade",
    "downgrades",
    "cuts guidance",
    "warning",
    "investigation",
    "offering",
    "bankruptcy",
    "layoff",
    "recall",
    "plunge",
}
HIGH_IMPACT_EVENT_TERMS = (
    "consumer price index",
    "employment situation",
    "producer price index",
    "gross domestic product",
    "personal income and outlays",
    "fomc",
)


def now_kst() -> datetime:
    return datetime.now(KST)


def cache_path() -> Path:
    configured = os.getenv("MARKET_INTELLIGENCE_FILE", "").strip()
    if configured:
        return Path(configured).expanduser()
    return Path(__file__).resolve().parents[1] / DEFAULT_CACHE_FILE


def empty_snapshot(reference: datetime | None = None) -> dict[str, Any]:
    current = reference or now_kst()
    return {
        "generated_at": None,
        "checked_at": current.isoformat(),
        "sources": [],
        "headlines": [],
        "events": [],
        "premarket": default_market_context(),
        "strategy": default_strategy_context(),
        "korea_strategy": default_korea_strategy_context(),
    }


def default_market_context() -> dict[str, Any]:
    return {
        "updated_at": None,
        "direction": "neutral",
        "risk_level": "normal",
        "qqq_trend_60m": None,
        "qqq_momentum_15m": None,
        "inverse_momentum_15m": None,
        "breadth_positive_pct": None,
        "position_size_multiplier": 1.0,
        "summary": "장전 시세 판단 대기",
    }


def default_strategy_context() -> dict[str, Any]:
    return {
        "direction": "neutral",
        "risk_level": "normal",
        "sentiment_score": 0,
        "position_size_multiplier": 1.0,
        "event_risk": None,
        "summary": "시장정보 수집 대기",
    }


def default_korea_strategy_context() -> dict[str, Any]:
    return {
        **default_strategy_context(),
        "us_direction": "neutral",
        "dart_filing_count": 0,
        "dart_high_risk_count": 0,
        "dart_blocked_codes": [],
        "dart_caution_codes": [],
        "dart_positive_codes": [],
        "dart_signal_by_code": {},
    }


def read_snapshot(path: Path | None = None) -> dict[str, Any]:
    target = path or cache_path()
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return empty_snapshot()
    if not isinstance(data, dict):
        return empty_snapshot()
    data.setdefault("sources", [])
    data.setdefault("headlines", [])
    data.setdefault("events", [])
    data.setdefault("premarket", default_market_context())
    data.setdefault("strategy", default_strategy_context())
    data.setdefault("korea_strategy", default_korea_strategy_context())
    return data


def write_snapshot(snapshot: dict[str, Any], path: Path | None = None) -> None:
    target = path or cache_path()
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(target.suffix + f".{os.getpid()}.{threading.get_ident()}.tmp")
    temporary.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(target)


def source_status(key: str, name: str, state: str, detail: str, count: int = 0) -> dict[str, Any]:
    return {"key": key, "name": name, "state": state, "detail": detail, "count": count}


def collect_market_intelligence(
    reference: datetime | None = None,
    session: requests.Session | None = None,
    path: Path | None = None,
) -> dict[str, Any]:
    current = reference or now_kst()
    client = session or requests.Session()
    previous = read_snapshot(path)
    sources: list[dict[str, Any]] = []
    headlines: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []

    benzinga_key = os.getenv("BENZINGA_API_KEY", "").strip()
    if benzinga_key:
        try:
            rows = fetch_benzinga_news(client, benzinga_key, current)
            headlines.extend(rows)
            sources.append(source_status("benzinga", "Benzinga 실시간 뉴스", "running", f"최신 뉴스 {len(rows)}건", len(rows)))
        except Exception as exc:
            sources.append(source_status("benzinga", "Benzinga 실시간 뉴스", "error", short_error(exc)))
            headlines.extend(rows_for_source(previous.get("headlines", []), "benzinga"))
    else:
        sources.append(source_status("benzinga", "Benzinga 실시간 뉴스", "not_configured", "BENZINGA_API_KEY 미설정"))

    dart_key = os.getenv("DART_API_KEY", "").strip()
    if dart_key:
        try:
            rows = fetch_dart_filings(client, dart_key, current)
            headlines.extend(rows)
            sources.append(source_status("dart", "OpenDART 공시", "running", f"최근 공시 {len(rows)}건", len(rows)))
        except Exception as exc:
            sources.append(source_status("dart", "OpenDART 공시", "error", short_error(exc)))
            headlines.extend(rows_for_source(previous.get("headlines", []), "dart"))
    else:
        sources.append(source_status("dart", "OpenDART 공시", "not_configured", "DART_API_KEY 미설정"))

    try:
        rows = fetch_sec_filings(client)
        headlines.extend(rows)
        sources.append(source_status("sec", "SEC EDGAR 공시", "running", f"최신 8-K {len(rows)}건", len(rows)))
    except Exception as exc:
        sources.append(source_status("sec", "SEC EDGAR 공시", "error", short_error(exc)))
        headlines.extend(rows_for_source(previous.get("headlines", []), "sec"))

    calendar_fetchers = (
        ("bls", "BLS 경제지표", fetch_bls_events),
        ("bea", "BEA 경제지표", fetch_bea_events),
        ("fed", "Fed FOMC", fetch_fomc_events),
    )
    for key, name, fetcher in calendar_fetchers:
        try:
            rows = fetcher(client, current)
            events.extend(rows)
            sources.append(source_status(key, name, "running", f"예정 {len(rows)}건", len(rows)))
        except Exception as exc:
            sources.append(source_status(key, name, "error", short_error(exc)))
            events.extend(rows_for_source(previous.get("events", []), key))

    # Keep enough room for each market-specific source. OpenDART can return
    # 100 rows by itself and must not crowd Benzinga or SEC rows out of the
    # shared cache consumed by the US and Korean UI tabs.
    headlines = dedupe_rows(headlines, ("url", "title"))[:200]
    events = sorted(dedupe_rows(events, ("time", "title")), key=lambda row: str(row.get("time") or ""))[:80]
    premarket = previous.get("premarket") if isinstance(previous.get("premarket"), dict) else default_market_context()
    strategy = build_strategy_context(headlines, events, premarket, current)
    korea_strategy = build_korea_strategy_context(headlines, strategy, current)
    snapshot = {
        "generated_at": current.isoformat(),
        "checked_at": current.isoformat(),
        "sources": sources,
        "headlines": headlines,
        "events": events,
        "premarket": premarket,
        "strategy": strategy,
        "korea_strategy": korea_strategy,
    }
    write_snapshot(snapshot, path)
    return snapshot


def fetch_benzinga_news(client: requests.Session, api_key: str, reference: datetime) -> list[dict[str, Any]]:
    date_from = (reference.astimezone(ET) - timedelta(days=1)).strftime("%Y-%m-%d")
    response = client.get(
        BENZINGA_NEWS_URL,
        params={"token": api_key, "pageSize": 50, "displayOutput": "full", "dateFrom": date_from},
        headers={"User-Agent": user_agent(), "Accept": "application/json"},
        timeout=12,
    )
    response.raise_for_status()
    payload = response.json()
    raw_rows = payload if isinstance(payload, list) else payload.get("news") or payload.get("data") or []
    rows = []
    for item in raw_rows:
        if not isinstance(item, dict):
            continue
        stocks = item.get("stocks") or []
        symbols = []
        for stock in stocks:
            symbol = stock.get("name") if isinstance(stock, dict) else stock
            if symbol:
                symbols.append(str(symbol).upper())
        title = clean_text(item.get("title") or item.get("headline") or "")
        if not title:
            continue
        rows.append(
            {
                "source": "benzinga",
                "source_name": "Benzinga",
                "title": title,
                "time": normalize_datetime(item.get("created") or item.get("updated"), reference),
                "url": item.get("url") or "",
                "symbols": symbols,
                "importance": item.get("importance"),
                "sentiment": headline_sentiment(title),
                "kind": "news",
            }
        )
    return rows


def fetch_sec_filings(client: requests.Session) -> list[dict[str, Any]]:
    response = client.get(
        SEC_FEED_URL,
        params={
            "action": "getcurrent",
            "type": "8-k",
            "company": "",
            "dateb": "",
            "owner": "include",
            "start": 0,
            "count": 40,
            "output": "atom",
        },
        headers={"User-Agent": user_agent(), "Accept-Encoding": "gzip, deflate"},
        timeout=12,
    )
    response.raise_for_status()
    return parse_sec_atom(response.content)


def fetch_dart_filings(client: requests.Session, api_key: str, reference: datetime) -> list[dict[str, Any]]:
    response = client.get(
        OPENDART_LIST_URL,
        params={
            "crtfc_key": api_key,
            "bgn_de": (reference.astimezone(KST) - timedelta(days=3)).strftime("%Y%m%d"),
            "end_de": reference.astimezone(KST).strftime("%Y%m%d"),
            "page_count": 100,
            "sort": "date",
            "sort_mth": "desc",
        },
        headers={"User-Agent": user_agent(), "Accept": "application/json"},
        timeout=12,
    )
    response.raise_for_status()
    payload = response.json()
    status = str(payload.get("status") or "")
    if status == "013":
        return []
    if status != "000":
        raise RuntimeError(f"OpenDART {status or 'invalid-response'}: {clean_text(payload.get('message') or '')}")
    return parse_dart_filings(payload.get("list") or [], reference)


def parse_dart_filings(rows: Iterable[dict[str, Any]], reference: datetime) -> list[dict[str, Any]]:
    filings = []
    for item in rows:
        if not isinstance(item, dict):
            continue
        company = clean_text(item.get("corp_name"))
        report = clean_text(item.get("report_nm"))
        receipt = re.sub(r"\D", "", str(item.get("rcept_no") or ""))
        stock_code = re.sub(r"[^0-9A-Z]", "", str(item.get("stock_code") or "").upper())
        if not report or not receipt:
            continue
        raw_date = re.sub(r"\D", "", str(item.get("rcept_dt") or ""))
        try:
            filed_at = datetime.strptime(raw_date, "%Y%m%d").replace(tzinfo=KST)
        except ValueError:
            filed_at = reference.astimezone(KST)
        title = f"{company} · {report}" if company else report
        sentiment, risk = dart_filing_signal(report)
        filings.append(
            {
                "source": "dart",
                "source_name": "OpenDART",
                "title": title,
                "time": filed_at.isoformat(),
                "url": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={receipt}",
                "symbols": [stock_code] if stock_code else [],
                "stock_code": stock_code,
                "company": company,
                "report_name": report,
                "importance": 5 if risk == "high" else 4 if risk == "elevated" or sentiment > 0 else 3,
                "sentiment": sentiment,
                "risk": risk,
                "kind": "filing",
            }
        )
    return filings


def dart_filing_signal(report_name: str) -> tuple[int, str]:
    normalized = clean_text(report_name).replace(" ", "")
    if any(term.replace(" ", "") in normalized for term in DART_HIGH_RISK_TERMS):
        return -2, "high"
    if any(term.replace(" ", "") in normalized for term in DART_CAUTION_TERMS):
        return -1, "elevated"
    if any(term.replace(" ", "") in normalized for term in DART_POSITIVE_TERMS):
        return 1, "normal"
    return 0, "normal"


def parse_sec_atom(payload: bytes | str) -> list[dict[str, Any]]:
    root = ElementTree.fromstring(payload)
    namespace = {"atom": "http://www.w3.org/2005/Atom"}
    rows = []
    for entry in root.findall("atom:entry", namespace):
        title = clean_text(entry.findtext("atom:title", default="", namespaces=namespace))
        updated = entry.findtext("atom:updated", default="", namespaces=namespace)
        summary = clean_text(entry.findtext("atom:summary", default="", namespaces=namespace))
        link = entry.find("atom:link", namespace)
        url = link.attrib.get("href", "") if link is not None else ""
        if not title:
            continue
        rows.append(
            {
                "source": "sec",
                "source_name": "SEC EDGAR",
                "title": title,
                "time": updated,
                "url": url,
                "symbols": [],
                "importance": 3,
                "sentiment": headline_sentiment(f"{title} {summary}"),
                "kind": "filing",
            }
        )
    return rows


def fetch_bls_events(client: requests.Session, reference: datetime) -> list[dict[str, Any]]:
    response = client.get(BLS_CALENDAR_URL, headers={"User-Agent": user_agent()}, timeout=12)
    response.raise_for_status()
    return parse_bls_ics(response.text, reference)


def parse_bls_ics(payload: str, reference: datetime) -> list[dict[str, Any]]:
    unfolded = re.sub(r"\r?\n[ \t]", "", payload)
    rows = []
    for block in re.findall(r"BEGIN:VEVENT(.*?)END:VEVENT", unfolded, re.DOTALL):
        start_match = re.search(r"^DTSTART[^:]*:(\d{8}T\d{6})", block, re.MULTILINE)
        title_match = re.search(r"^SUMMARY:(.+)$", block, re.MULTILINE)
        if not start_match or not title_match:
            continue
        event_time = datetime.strptime(start_match.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=ET)
        if event_time < reference.astimezone(ET) - timedelta(hours=4):
            continue
        title = clean_text(title_match.group(1).replace("\\,", ","))
        rows.append(event_row("bls", "BLS", title, event_time, BLS_CALENDAR_URL))
    return sorted(rows, key=lambda row: row["time"])[:30]


def fetch_bea_events(client: requests.Session, reference: datetime) -> list[dict[str, Any]]:
    response = client.get(BEA_CALENDAR_URL, headers={"User-Agent": user_agent()}, timeout=12)
    response.raise_for_status()
    return parse_bea_schedule(response.text, reference)


def parse_bea_schedule(payload: str, reference: datetime) -> list[dict[str, Any]]:
    year_match = re.search(r"scheduled-release-date[^>]*[^<]*>Year\s+(\d{4})", payload, re.IGNORECASE)
    year = int(year_match.group(1)) if year_match else reference.astimezone(ET).year
    row_pattern = re.compile(
        r'<td class="scheduled-date[^>]*>\s*<div class="release-date">(.*?)</div>\s*'
        r'<small[^>]*>(.*?)</small>.*?'
        r'<td class="release-title[^>]*>(.*?)</td>',
        re.IGNORECASE | re.DOTALL,
    )
    rows = []
    for date_text, time_text, title_html in row_pattern.findall(payload):
        title = clean_text(title_html)
        try:
            event_time = datetime.strptime(f"{year} {clean_text(date_text)} {clean_text(time_text)}", "%Y %B %d %I:%M %p").replace(tzinfo=ET)
        except ValueError:
            continue
        if event_time < reference.astimezone(ET) - timedelta(hours=4):
            continue
        rows.append(event_row("bea", "BEA", title, event_time, BEA_CALENDAR_URL))
    return sorted(rows, key=lambda row: row["time"])[:30]


def fetch_fomc_events(client: requests.Session, reference: datetime) -> list[dict[str, Any]]:
    response = client.get(FOMC_CALENDAR_URL, headers={"User-Agent": user_agent()}, timeout=12)
    response.raise_for_status()
    return parse_fomc_schedule(response.text, reference)


def parse_fomc_schedule(payload: str, reference: datetime) -> list[dict[str, Any]]:
    year = reference.astimezone(ET).year
    year_start = payload.find(f">{year} FOMC Meetings<")
    if year_start < 0:
        return []
    year_end = payload.find("panel-heading", year_start + 20)
    section = payload[year_start : year_end if year_end > year_start else None]
    pattern = re.compile(
        r'fomc-meeting__month[^>]*>\s*<strong>([^<]+)</strong>.*?'
        r'fomc-meeting__date[^>]*>([^<]+)</div>',
        re.IGNORECASE | re.DOTALL,
    )
    rows = []
    for month, dates in pattern.findall(section):
        digits = re.findall(r"\d+", dates)
        if not digits:
            continue
        decision_day = int(digits[-1])
        try:
            event_time = datetime.strptime(f"{year} {clean_text(month)} {decision_day} 14:00", "%Y %B %d %H:%M").replace(tzinfo=ET)
        except ValueError:
            continue
        if event_time < reference.astimezone(ET) - timedelta(hours=4):
            continue
        rows.append(event_row("fed", "Federal Reserve", "FOMC 금리결정·성명서", event_time, FOMC_CALENDAR_URL, importance=5))
    return sorted(rows, key=lambda row: row["time"])[:10]


def event_row(
    source: str,
    source_name: str,
    title: str,
    event_time: datetime,
    url: str,
    importance: int | None = None,
) -> dict[str, Any]:
    impact = importance if importance is not None else (5 if is_high_impact_event(title) else 2)
    return {
        "source": source,
        "source_name": source_name,
        "title": title,
        "time": event_time.astimezone(KST).isoformat(),
        "url": url,
        "importance": impact,
        "kind": "calendar",
    }


def market_context_from_candidates(candidates: Iterable[Any], reference: datetime | None = None) -> dict[str, Any]:
    current = reference or now_kst()
    normalized = []
    for candidate in candidates:
        if isinstance(candidate, dict):
            symbol = str(candidate.get("symbol") or "").upper()
            metrics = candidate.get("metrics") or candidate
        else:
            symbol = str(getattr(candidate, "symbol", "")).upper()
            metrics = getattr(candidate, "metrics", {}) or {}
        normalized.append((symbol, metrics))

    by_symbol = {symbol: metrics for symbol, metrics in normalized if symbol}
    qqq = by_symbol.get("QQQ", {})
    qqq_trend = number_or_none(qqq.get("trend_60m"))
    qqq_momentum = number_or_none(qqq.get("momentum_15m"))
    qqq_session_change = number_or_none(qqq.get("session_change_pct"))
    qqq_open_change = number_or_none(qqq.get("open_change_pct"))
    qqq_above_vwap = qqq.get("above_session_vwap")
    soxl = by_symbol.get("SOXL", {})
    soxs = by_symbol.get("SOXS", {})
    soxl_trend = number_or_none(soxl.get("trend_60m"))
    soxl_momentum = number_or_none(soxl.get("momentum_15m"))
    soxl_session_change = number_or_none(soxl.get("session_change_pct"))
    soxl_above_vwap = soxl.get("above_session_vwap")
    soxs_momentum = number_or_none(soxs.get("momentum_15m"))
    soxs_session_change = number_or_none(soxs.get("session_change_pct"))
    inverse_momentum = max(
        (number_or_none(by_symbol.get(symbol, {}).get("momentum_15m")) or -999.0 for symbol in ("SQQQ", "SOXS")),
        default=-999.0,
    )
    inverse_symbols = {"SQQQ", "SOXS", *US_SINGLE_STOCK_INVERSE_ETFS}
    regular_rows = [metrics for symbol, metrics in normalized if symbol not in inverse_symbols]
    measured = [number_or_none(metrics.get("trend_60m")) for metrics in regular_rows]
    measured = [value for value in measured if value is not None]
    breadth = (sum(1 for value in measured if value > 0) / len(measured) * 100) if measured else None

    qqq_bearish = bool(
        (qqq_session_change is not None and qqq_session_change <= -0.25)
        or (qqq_open_change is not None and qqq_open_change <= -0.35)
        or (qqq_momentum is not None and qqq_momentum <= -0.10)
    )
    semiconductor_bearish = bool(
        (soxl_session_change is not None and soxl_session_change <= -1.00)
        or (soxl_trend is not None and soxl_trend <= -0.40)
        or (soxl_momentum is not None and soxl_momentum <= -0.25)
        or (soxs_session_change is not None and soxs_session_change >= 1.00)
        or (soxs_momentum is not None and soxs_momentum >= 0.25)
    )
    technology_recovery = bool(
        qqq_above_vwap is True
        and soxl_above_vwap is True
        and qqq_momentum is not None
        and qqq_momentum >= 0.20
        and soxl_momentum is not None
        and soxl_momentum >= 0.50
    )
    technology_regime = (
        "bullish_recovery"
        if technology_recovery
        else "bearish" if semiconductor_bearish and qqq_bearish else "neutral"
    )

    direction = "neutral"
    if technology_recovery:
        direction = "bullish"
    elif technology_regime == "bearish":
        direction = "bearish"
    elif qqq_session_change is not None and qqq_session_change <= -0.50:
        direction = "bearish"
    elif qqq_session_change is not None and qqq_session_change >= 0.50 and (qqq_momentum or 0) >= 0:
        direction = "bullish"
    elif qqq_trend is not None and (qqq_trend <= -0.15 or (qqq_momentum is not None and qqq_momentum <= -0.10)):
        direction = "bearish"
    elif inverse_momentum > 0.15 and (qqq_momentum is None or inverse_momentum > qqq_momentum + 0.15):
        direction = "bearish"
    elif qqq_trend is not None and qqq_trend >= 0.15 and (qqq_momentum or 0) >= 0:
        direction = "bullish"

    risk_level = "elevated" if direction == "bearish" or technology_recovery else "normal"
    multiplier = 0.85 if technology_recovery else 0.80 if direction == "bearish" else 1.0
    labels = {"bearish": "하락·인버스 우선", "bullish": "상승·롱 우선", "neutral": "방향 중립"}
    qqq_label = f"QQQ 60분 {qqq_trend:+.2f}%" if qqq_trend is not None else "QQQ 데이터 대기"
    session_label = f"QQQ 당일 {qqq_session_change:+.2f}%" if qqq_session_change is not None else "QQQ 당일 등락 대기"
    breadth_label = f"상승 비중 {breadth:.0f}%" if breadth is not None else "시장 폭 대기"
    technology_label = (
        "기술주 VWAP 회복"
        if technology_recovery
        else "반도체 약세 확인" if technology_regime == "bearish" else "반도체 중립"
    )
    return {
        "updated_at": current.isoformat(),
        "direction": direction,
        "risk_level": risk_level,
        "qqq_trend_60m": qqq_trend,
        "qqq_momentum_15m": qqq_momentum,
        "qqq_session_change_pct": qqq_session_change,
        "qqq_open_change_pct": qqq_open_change,
        "qqq_above_session_vwap": qqq_above_vwap,
        "qqq_bearish": qqq_bearish,
        "soxl_trend_60m": soxl_trend,
        "soxl_momentum_15m": soxl_momentum,
        "soxl_session_change_pct": soxl_session_change,
        "soxl_above_session_vwap": soxl_above_vwap,
        "soxs_session_change_pct": soxs_session_change,
        "semiconductor_bearish": semiconductor_bearish,
        "technology_recovery": technology_recovery,
        "technology_regime": technology_regime,
        "inverse_momentum_15m": None if inverse_momentum <= -999 else inverse_momentum,
        "breadth_positive_pct": round(breadth, 1) if breadth is not None else None,
        "position_size_multiplier": multiplier,
        "summary": f"{labels[direction]} · {technology_label} · {session_label} · {qqq_label} · {breadth_label}",
    }


def update_market_context(context: dict[str, Any], path: Path | None = None) -> dict[str, Any]:
    snapshot = read_snapshot(path)
    snapshot["premarket"] = context
    snapshot["strategy"] = build_strategy_context(
        snapshot.get("headlines") or [],
        snapshot.get("events") or [],
        context,
        now_kst(),
    )
    snapshot["korea_strategy"] = build_korea_strategy_context(
        snapshot.get("headlines") or [],
        snapshot["strategy"],
        now_kst(),
    )
    snapshot["checked_at"] = now_kst().isoformat()
    write_snapshot(snapshot, path)
    return snapshot


def build_strategy_context(
    headlines: list[dict[str, Any]],
    events: list[dict[str, Any]],
    premarket: dict[str, Any],
    reference: datetime,
) -> dict[str, Any]:
    sentiment_values = [int(row.get("sentiment") or 0) for row in headlines if row.get("source") == "benzinga"]
    sentiment_score = max(-5, min(5, sum(sentiment_values[-30:])))
    direction = str(premarket.get("direction") or "neutral")
    if direction == "neutral":
        if sentiment_score <= -2:
            direction = "bearish"
        elif sentiment_score >= 2:
            direction = "bullish"

    upcoming = next_high_impact_event(events, reference)
    minutes_to_event: int | None = None
    event_risk = None
    if upcoming:
        event_time = parse_datetime(upcoming.get("time"))
        if event_time is not None:
            minutes_to_event = int((event_time - reference.astimezone(event_time.tzinfo or KST)).total_seconds() / 60)
            if -15 <= minutes_to_event <= 30:
                event_risk = "high"
            elif 30 < minutes_to_event <= 120:
                event_risk = "elevated"

    risk_level = str(premarket.get("risk_level") or "normal")
    if event_risk == "high" or sentiment_score <= -4:
        risk_level = "high"
    elif event_risk == "elevated" or sentiment_score <= -2 or direction == "bearish":
        risk_level = "elevated"
    multiplier = {"high": 0.55, "elevated": 0.75, "normal": 1.0}.get(risk_level, 1.0)
    multiplier = min(multiplier, float(premarket.get("position_size_multiplier") or 1.0))

    direction_label = {"bearish": "인버스 우선", "bullish": "롱 우선", "neutral": "중립"}.get(direction, "중립")
    risk_label = {"high": "고위험", "elevated": "주의", "normal": "정상"}.get(risk_level, risk_level)
    event_label = ""
    if upcoming and minutes_to_event is not None and -15 <= minutes_to_event <= 24 * 60:
        timing = f"{minutes_to_event}분 전" if minutes_to_event >= 0 else f"발표 {abs(minutes_to_event)}분 후"
        event_label = f" · {upcoming.get('title')} {timing}"
    return {
        "direction": direction,
        "risk_level": risk_level,
        "sentiment_score": sentiment_score,
        "position_size_multiplier": round(multiplier, 2),
        "event_risk": event_risk,
        "next_event": upcoming,
        "summary": f"{direction_label} · {risk_label} · 진입규모 {multiplier:.0%}{event_label}",
    }


def build_korea_strategy_context(
    headlines: list[dict[str, Any]],
    base_strategy: dict[str, Any],
    reference: datetime,
) -> dict[str, Any]:
    cutoff = reference.astimezone(KST).date() - timedelta(days=3)
    filings = []
    for row in headlines:
        if row.get("source") != "dart":
            continue
        filed_at = parse_datetime(row.get("time"))
        if filed_at is not None and filed_at.astimezone(KST).date() < cutoff:
            continue
        filings.append(row)

    signal_by_code: dict[str, dict[str, Any]] = {}
    for row in filings:
        code = re.sub(r"[^0-9A-Z]", "", str(row.get("stock_code") or "").upper())
        if not code:
            continue
        sentiment = int(row.get("sentiment") or 0)
        risk = str(row.get("risk") or "normal")
        existing = signal_by_code.get(code)
        if existing is None or (risk == "high" and existing.get("risk") != "high") or sentiment < int(existing.get("sentiment") or 0):
            signal_by_code[code] = {
                "sentiment": sentiment,
                "risk": risk,
                "title": row.get("title"),
                "url": row.get("url"),
            }

    blocked = sorted(code for code, value in signal_by_code.items() if value.get("risk") == "high")
    caution = sorted(code for code, value in signal_by_code.items() if value.get("risk") == "elevated")
    positive = sorted(code for code, value in signal_by_code.items() if int(value.get("sentiment") or 0) > 0)
    base_summary = str(base_strategy.get("summary") or "미국장·뉴스 중립")
    dart_summary = f"OpenDART {len(filings)}건"
    if blocked:
        dart_summary += f" · 고위험 {len(blocked)}종목 진입차단"
    elif caution:
        dart_summary += f" · 주의 {len(caution)}종목"
    return {
        **base_strategy,
        "us_direction": str(base_strategy.get("direction") or "neutral"),
        "dart_filing_count": len(filings),
        "dart_high_risk_count": len(blocked),
        "dart_blocked_codes": blocked,
        "dart_caution_codes": caution,
        "dart_positive_codes": positive,
        "dart_signal_by_code": signal_by_code,
        "summary": f"{base_summary} · {dart_summary}",
    }


def next_high_impact_event(events: list[dict[str, Any]], reference: datetime) -> dict[str, Any] | None:
    candidates = []
    for row in events:
        if int(row.get("importance") or 0) < 4:
            continue
        event_time = parse_datetime(row.get("time"))
        if event_time is None or event_time < reference.astimezone(event_time.tzinfo or KST) - timedelta(minutes=15):
            continue
        candidates.append((event_time, row))
    return min(candidates, key=lambda item: item[0])[1] if candidates else None


class MarketIntelligenceWorker:
    def __init__(self, refresh_seconds: int = DEFAULT_REFRESH_SECONDS, path: Path | None = None) -> None:
        self.refresh_seconds = max(60, refresh_seconds)
        self.path = path
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="market-intelligence", daemon=True)

    def start(self) -> None:
        if not self._thread.is_alive():
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=2)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                collect_market_intelligence(path=self.path)
            except Exception:
                # Market intelligence must never terminate the order engine.
                pass
            self._stop.wait(self.refresh_seconds)


def headline_sentiment(value: str) -> int:
    normalized = clean_text(value).lower()
    positive = sum(1 for term in POSITIVE_TERMS if term in normalized)
    negative = sum(1 for term in NEGATIVE_TERMS if term in normalized)
    return max(-2, min(2, positive - negative))


def is_high_impact_event(title: str) -> bool:
    normalized = clean_text(title).lower()
    return any(term in normalized for term in HIGH_IMPACT_EVENT_TERMS)


def user_agent() -> str:
    return os.getenv("MARKET_DATA_USER_AGENT", "Lidy Trade market-intelligence admin@example.com").strip()


def clean_text(value: Any) -> str:
    text = html.unescape(re.sub(r"<[^>]+>", " ", str(value or "")))
    return re.sub(r"\s+", " ", text).strip()


def short_error(exc: Exception) -> str:
    message = clean_text(str(exc))
    message = re.sub(r"(?i)(token|api[_-]?key)=([^&\s]+)", r"\1=[redacted]", message)
    for name in ("BENZINGA_API_KEY", "DART_API_KEY"):
        secret = os.getenv(name, "").strip()
        if secret:
            message = message.replace(secret, "[redacted]")
    return message[:180] or exc.__class__.__name__


def rows_for_source(rows: Iterable[dict[str, Any]], source: str) -> list[dict[str, Any]]:
    return [dict(row) for row in rows if row.get("source") == source]


def dedupe_rows(rows: Iterable[dict[str, Any]], keys: tuple[str, ...]) -> list[dict[str, Any]]:
    seen = set()
    result = []
    for row in rows:
        key = tuple(str(row.get(item) or "") for item in keys)
        if key in seen:
            continue
        seen.add(key)
        result.append(row)
    return result


def normalize_datetime(value: Any, fallback: datetime) -> str:
    parsed = parse_datetime(value)
    return (parsed or fallback).astimezone(KST).isoformat()


def parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=KST)
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        try:
            parsed = parsedate_to_datetime(raw)
        except (TypeError, ValueError, OverflowError):
            return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=ET)


def number_or_none(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
