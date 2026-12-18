# Mac용 키움 미국주식 실시간 브리지

Windows가 키움 미국주식 모의 WebSocket에서 실시간 체결가(`FE`)를 받고, Mac에는
인증된 WebSocket 프로토콜 v2로 전달합니다. 주문 기능은 포함하지 않습니다.

## 접속 정보

- 국내주식 OCX 브리지: `ws://127.0.0.1:8765`, 프로토콜 v1
- 미국주식 모의 브리지: `ws://127.0.0.1:8766`, 프로토콜 v2
- 미국 브리지 인증 토큰: Windows의 `.kiwoom-us-bridge-token`
- Windows 상태 파일: `runtime/us-bridge-status.json`
- Windows 로그: `logs/us-bridge.log`

8766 포트는 인터넷에 공개하지 말고 Mac의 사설 IP에서만 접근하도록 제한합니다.

## Mac 설정

토큰은 환경변수에 직접 두지 않고 다음 파일에 저장하는 것을 권장합니다.

```bash
mkdir -p .secrets/kiwoom
cp /path/to/windows/.kiwoom-us-bridge-token .secrets/kiwoom/us_bridge_token.txt
chmod 600 .secrets/kiwoom/us_bridge_token.txt
```

`.env`에는 다음을 설정합니다.

```dotenv
KIWOOM_US_BRIDGE_ENABLED=false
KIWOOM_US_BRIDGE_URL=ws://127.0.0.1:8766
KIWOOM_US_BRIDGE_TOKEN_FILE=.secrets/kiwoom/us_bridge_token.txt
KIWOOM_US_BRIDGE_MIN_SYMBOLS=50
KIWOOM_US_BRIDGE_MAX_SYMBOLS=200
KIWOOM_US_BRIDGE_STATUS_FILE=logs/us-kiwoom-ws-status.json
```

인증 및 연결 확인:

```bash
lidy-us-kiwoom-bridge --env-file .env --check
```

사전 점검이 성공한 뒤에만 `KIWOOM_US_BRIDGE_ENABLED=true`로 바꾸고
`deploy/launchd/com.lidy.trader.us-kiwoom-ws.plist.example`를 설치합니다.

## 인증 및 메시지

연결 직후 5초 안에 다음 인증 메시지를 보냅니다.

```json
{"type":"auth","token":"Windows 토큰 값"}
```

성공하면 `hello`와 종목별 `snapshot`, 이후 `trade`, 10초마다 `heartbeat`를 받습니다.

```json
{
  "type": "trade",
  "version": 2,
  "market": "US",
  "exchange": "ND",
  "exchange_name": "NASDAQ",
  "symbol": "AAPL",
  "storage_symbol": "ND:AAPL",
  "price": 211.25,
  "trade_volume": 10,
  "best_bid": 211.24,
  "best_ask": 211.26,
  "market_time": "093001",
  "received_at": "2026-07-20T14:30:01.123456Z",
  "sequence": 123
}
```

거래소 코드는 `ND`(NASDAQ), `NY`(NYSE), `NA`(AMEX)입니다.

## 구독 종목 교체

세션당 최대 200종목이며, `replace_symbols`에는 거래소와 종목을 함께 보냅니다.

```json
{
  "type": "replace_symbols",
  "request_id": "고유 UUID",
  "market": "US",
  "symbols": [
    {"exchange": "ND", "symbol": "AAPL"},
    {"exchange": "ND", "symbol": "NVDA"},
    {"exchange": "NY", "symbol": "PLTR"}
  ]
}
```

성공 시 같은 `request_id`를 포함한 `subscribed`가 반환됩니다. 브리지가 ACK에
종목 배열을 생략해도 Mac 수집기는 요청했던 종목을 적용하며, 최소 구독 수보다
적으면 연결을 재시도합니다.

## 수신·저장 처리 원칙

WebSocket 수신 콜백에서는 인증, 검증, sequence 확인 후 내부 큐에 즉시 넣습니다.
DB 커밋, 바 생성, 전략 계산은 별도 작업자가 기본 500건/0.1초 배치로 처리합니다.
큐가 가득 차면 무한히 키우지 않고 상태를 `backpressure`로 기록한 뒤 재연결합니다.

`snapshot`은 연결 복구용 최신 상태이므로 가상체결이나 거래내역으로 저장하지 않습니다.
`sequence`가 연속되지 않으면 `sequence_gaps`를 증가시키고,
`heartbeat.dropped_count` 증가도 별도 기록합니다.

미국 브리지는 단일종목 레버리지·인버스 ETF와 S&P 500 우선 종목(최대 200개)을
실시간으로 받고, 전체 S&P 500 목록의 나머지는 기존 REST 수집기가 보완합니다.
따라서 WebSocket이 일시적으로 끊겨도 REST 경로를 먼저 중단하지 않습니다.
