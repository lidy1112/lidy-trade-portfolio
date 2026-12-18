# Lidy Trade — 멀티 증권사·거래소 실시간 시세 수집 및 자동매매 시스템

> **포트폴리오 공개용 스냅샷 저장소**  
> 한국투자증권(KIS)·키움증권·업비트·빗썸을 아우르는 실시간 시세 수집, 시계열 적재(PostgreSQL), 웹 모니터링 대시보드, 모의·가드 주문 실행 시스템에서 내부 IP·계좌번호 등 운영 식별자를 제거해 공개한 저장소입니다.

## 프로젝트 개요

국내/미국 주식 및 암호화폐 시장의 실시간 체결 데이터를 안정적으로 수집·적재하고, 전략별 모의투자(Paper Trading)와 가드된 주문 실행, 실시간 웹 대시보드를 제공하는 멀티 브로커 트레이딩 플랫폼입니다.

## 시스템 아키텍처

```mermaid
flowchart LR
    KIS["KIS Open API (REST + Overseas/Domestic WS)"]
    KW["Kiwoom REST API & Windows OCX Bridge WS"]
    Crypto["Upbit / Bithumb API"]
    Ingest["Collector & Memory Queue (100k Buffer)"]
    Writer["Batch DB Worker (500 rows / 0.1s Multi-row SQL)"]
    PG["PostgreSQL (ticks / bars_1m / paper_trades)"]
    Engine["Strategy & Guarded Executor (Paper / Mock)"]
    UI["Web Monitoring Dashboard (JS/HTML/CSS)"]

    KIS --> Ingest
    KW --> Ingest
    Crypto --> Ingest
    Ingest -->|"Non-blocking Queue"| Writer
    Writer --> PG
    PG --> Engine
    PG --> UI
    Engine -->|"Idempotent Guarded Orders"| KW
    Engine -->|"Idempotent Guarded Orders"| KIS
```

## 주요 기술 스택

- **Backend / Engine**: Python 3, `pg8000`, `websocket-client`, `requests`, `PyJWT`
- **Frontend**: Vanilla JavaScript / HTML / CSS 실시간 모니터링·차트 대시보드
- **Database**: PostgreSQL (`ticks`, `bars_1m`, 주문/포지션/전략 성과 테이블)
- **Infra & Ops**: Docker, Docker Compose, Docker Secret / 파일 기반 권한 격리 자격증명(`chmod 600`)
- **Testing**: `tests/` 내 31개 단위·통합 테스트 (`test_overseas_ws.py`, `test_paper_engine_lock.py`, `test_market_ui_routes.py`, `test_live_accounting.py` 등)

## 핵심 엔지니어링 하이라이트

1. **외부 API 제약 극복 — REST + WebSocket 하이브리드 시세 수집 (`kis_us_trader/overseas_ws.py`)**
   - 한국투자증권(KIS) 실시간 구독이 계좌당 1세션·총 41건으로 제한되는 제약을 해결하기 위해, 체결통보 1건을 확보하고 보유·우선 매매 40종목은 WebSocket으로, S&P 500 전체 탐색은 REST 수집기로 분리하는 하이브리드 구조를 설계했습니다.
2. **비블로킹 고빈도 틱 적재 파이프라인 (`kiwoom_bridge_ws.py`, `kiwoom_us_bridge_ws.py`)**
   - WebSocket 수신 콜백은 10만 건 메모리 큐 적재만 수행하고, 별도 DB 워커가 500건 또는 0.1초 단위로 `ticks`와 `bars_1m`을 다중 행 SQL로 배치 저장해 DB 지연이 실시간 수신을 막지 않도록 분리했습니다.
   - 수신/저장 건수, 큐 깊이, 드롭 건수를 상태 파일과 UI 파이프라인(`프로세스 → 웹소켓 → 실시간 틱 → DB 저장`)으로 관측할 수 있습니다.
3. **주문 멱등성 및 안전 가드레일 (`kiwoom_trader/mock_executor.py`, `us_mock_executor.py`)**
   - 네트워크 응답 유실 주문은 중복 체결을 막기 위해 `UNKNOWN` 상태로 고정하여 자동 재주문을 차단합니다.
   - 주문 전 계좌 일치 검증(`ka00001`, 불일치 시 `waiting_account` 잠금 및 잔고 숨김), 종목별 증거금률 사전 조회(`kt00011`), `--dry-run` 사전 검증 CLI를 구현했습니다.
4. **크로스플랫폼 키움 REST API 모듈 (`kiwoom_trader/`)**
   - Windows 전용 OpenAPI+ 의존성을 줄이기 위해 macOS/Linux/NAS 환경에서 Docker Secret과 함께 동작하는 키움 REST API CLI/연동 모듈을 구축했습니다.

## 실행 및 테스트

```bash
# 의존성 설치
uv sync

# 키·DB 없이 S&P 500 우선 40종목 구독키 사전 검증
.venv/bin/python -m kis_us_trader.overseas_ws \
  --symbols SP500 --max-symbols 40 --env-file .env.example --dry-run

# 자동화 테스트 실행 (31개 테스트 파일)
pytest tests/
```
