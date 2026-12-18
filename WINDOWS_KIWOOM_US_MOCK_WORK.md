# Windows 키움 미국주식 모의투자 작업 명세

작성일: 2026-07-20  
대상: Windows 키움 국내 실시간 브리지 운영자 및 미국주식 모의투자 연동 개발자

## 1. 결론

키움 미국주식 REST API와 WebSocket은 macOS에서 직접 연결할 수 있으므로, 미국주식
모의투자 참가신청 때문에 Windows 프로그램을 반드시 수정할 필요는 없다.

권장 구성은 다음과 같다.

- Windows: 기존 국내주식 OpenAPI+ OCX 실시간 브리지만 유지
- Mac: 키움 미국주식 모의 REST/WebSocket, 주문, 잔고 및 체결 동기화 담당
- NAS: DB와 외부 접속용 웹 UI만 담당

따라서 Windows의 **필수 작업은 기존 국내 브리지의 정상 동작 확인과 자동 복구 보강**이다.
미국 시세나 주문도 Windows를 거치게 만들고 싶은 경우에만 이 문서의 선택 작업을
추가한다.

## 2. 현재 구성

```text
[Windows]
키움 OpenAPI+ OCX (국내)
        ↓ 실시간 체결
WebSocket 브리지 ws://127.0.0.1:8765
        ↓ 인증된 JSON 메시지

[Mac]
국내 브리지 수집기 → PostgreSQL → 한국 전략 → 키움 국내 모의주문

[Mac, 미국]
키움 REST 시세 → PostgreSQL → 미국 전략
```

현재 Windows 브리지 프로토콜은 버전 1이며 국내주식 종목코드와 체결 메시지만 처리한다.
Mac 수집기는 `auth`, `hello`, `heartbeat`, `trade`, `replace_symbols`, `subscribed` 메시지를
사용한다.

## 3. Windows 필수 작업

### 3.1 기존 국내 브리지 유지

- 기존 포트 `8765`와 브리지 인증 토큰을 유지한다.
- Windows IP를 고정하거나 DHCP 예약을 유지한다.
- 인바운드 방화벽은 Mac의 사설 IP에서 오는 TCP `8765`만 허용한다.
- 브리지 인증 토큰, 키움 ID 및 인증서 관련 파일을 공유 폴더에 두지 않는다.
- 미국 모의투자 App Key/App Secret을 국내 OCX 브리지에 복사하지 않는다.

### 3.2 자동 시작과 장애 복구

- Windows 로그인 후 키움 OpenAPI+ 로그인이 완료되면 브리지를 자동 실행한다.
- OCX 로그인 세션이 끊기면 브리지 상태를 `kiwoom_connected=false`로 전송한다.
- 브리지 프로세스가 종료되면 작업 스케줄러가 다시 실행하도록 설정한다.
- 절전, 최대 절전, 자동 재부팅 후 로그인 대기 상태 때문에 수집이 멈추지 않도록 한다.
- 시스템 시간은 Windows 시간 서비스로 자동 동기화한다.

권장 작업 스케줄러 조건:

```text
트리거: 사용자 로그인 시
실패 시 다시 시작: 1분 간격, 999회
이미 실행 중인 경우: 새 인스턴스를 시작하지 않음
네트워크 사용 가능 시에만 시작: 사용
```

### 3.3 브리지 상태 메시지 확인

`hello` 메시지에는 최소한 다음 값이 있어야 한다.

```json
{
  "type": "hello",
  "version": 1,
  "bridge_instance_id": "generated-instance-id",
  "kiwoom_connected": true,
  "symbols": ["005930", "000660"],
  "capabilities": ["replace_symbols"],
  "snapshot_count": 0,
  "dropped_count": 0,
  "last_sequence": 12345
}
```

`heartbeat`은 장중 여부와 무관하게 주기적으로 전송한다.

```json
{
  "type": "heartbeat",
  "bridge_instance_id": "generated-instance-id",
  "kiwoom_connected": true,
  "dropped_count": 0,
  "last_sequence": 12345,
  "sent_at": "2026-07-20T09:01:00+09:00"
}
```

### 3.4 국내 실시간 메시지 품질

- `sequence`는 브리지 프로세스가 살아 있는 동안 단조 증가해야 한다.
- 체결 이벤트 큐가 넘치면 `dropped_count`를 증가시킨다.
- 가격과 수량의 부호는 원본과 관계없이 숫자로 전달한다.
- 오래된 이벤트를 재접속 후 다시 보내지 않는다.
- 구독 교체 요청은 `request_id`를 그대로 포함해 ACK를 반환한다.

## 4. Windows에서 미국 브리지를 추가하는 경우의 선택 작업

이 절은 선택 사항이다. 키움 미국 REST/WebSocket은 Mac에서 직접 연결할 수 있으므로,
Windows를 단일 브로커 게이트웨이로 운영하려는 경우에만 구현한다.

### 4.1 별도 프로세스와 포트 사용

- 국내 OCX 브리지와 미국 REST/WebSocket 브리지를 별도 프로세스로 분리한다.
- 미국 브리지 권장 포트는 `8766`이다.
- 국내 장애가 미국 연결을 종료시키거나 그 반대가 되지 않도록 한다.
- 처음에는 시세 전용으로 실행하고 주문 기능은 비활성화한다.

권장 설정 예시:

```text
KIWOOM_MODE=mock
KIWOOM_US_WS_URL=wss://mockapi.kiwoom.com:10000/api/us/websocket
KIWOOM_US_BRIDGE_LISTEN=0.0.0.0:8766
KIWOOM_US_BRIDGE_TOKEN_FILE=C:\lidy\secrets\bridge-token.txt
KIWOOM_US_CREDENTIALS_FILE=C:\lidy\secrets\kiwoom-us-mock.txt
KIWOOM_US_ORDER_ENABLED=false
```

실제 App Key, App Secret 및 토큰 값은 설정 예시나 로그에 기록하지 않는다.

### 4.2 미국 WebSocket 연결

- 모의 도메인 `wss://mockapi.kiwoom.com:10000/api/us/websocket`을 사용한다.
- 거래소 코드는 `ND`(NASDAQ), `NY`(NYSE), `NA`(AMEX)로 통일한다.
- 체결가와 최우선 호가를 우선 구독하고, 필요한 경우 10호가를 추가한다.
- 끊김 시 1초부터 최대 30초까지 지수 백오프로 재연결한다.
- 재연결 후 기존 종목을 자동 재등록한다.
- 인증 실패와 구독 제한 오류를 정상 연결 상태로 표시하지 않는다.

키움 공식 가이드:

- 미국주식 WebSocket: <https://openapi.kiwoom.com/m/guide/apiguide?apiId=FT&jobTp=FS_JOB_TP&jobTpCode=40>
- 모의투자 이용안내: <https://openapi.kiwoom.com/intro/mockInvestInfo?dummyVal=0>

### 4.3 미국 브리지 프로토콜 버전 2

미국 데이터를 기존 브리지로 전달하려면 프로토콜 버전을 `2`로 올리고 `market`과
`exchange`를 필수 필드로 만든다. 버전 1 국내 클라이언트와 혼용하지 않는다.

연결 메시지 예시:

```json
{
  "type": "hello",
  "version": 2,
  "bridge_instance_id": "generated-instance-id",
  "kiwoom_connected": true,
  "markets": ["US"],
  "symbols": ["ND:AAPL", "ND:NVDA", "NY:BRK/B"],
  "capabilities": ["replace_symbols", "us_trade", "us_quote"],
  "dropped_count": 0,
  "last_sequence": 1
}
```

종목 교체 요청:

```json
{
  "type": "replace_symbols",
  "request_id": "uuid",
  "market": "US",
  "symbols": [
    {"symbol": "AAPL", "exchange": "ND"},
    {"symbol": "NVDA", "exchange": "ND"},
    {"symbol": "BRK/B", "exchange": "NY"}
  ]
}
```

체결 메시지:

```json
{
  "type": "trade",
  "version": 2,
  "market": "US",
  "exchange": "ND",
  "symbol": "AAPL",
  "price": "333.74",
  "trade_volume": "10",
  "best_bid": "333.73",
  "best_ask": "333.75",
  "market_time": "193015",
  "received_at": "2026-07-20T19:30:15-04:00",
  "sequence": 2
}
```

시간 필드는 거래소 현지시간과 UTC 오프셋이 포함된 수신시간을 함께 전달한다. 서머타임을
고정 오프셋으로 계산하지 않는다.

### 4.4 주문 기능을 Windows에 넣는 경우

주문 기능 역시 선택 사항이며 시세 브리지 검증이 끝난 뒤 별도 단계로 활성화한다.

- 모의 도메인만 허용하고 운영 도메인은 코드와 방화벽 양쪽에서 차단한다.
- 미국주식 매수 `ust20000`과 매도, 정정, 취소 TR을 각각 구현한다.
- 잔고, 외화 예수금, 주문 가능 수량, 미체결 및 당일 체결 조회를 구현한다.
- 주문 수량은 정수 주식만 허용한다.
- `client_order_id` 또는 `paper_trade_id`를 중복 방지 키로 저장한다.
- 응답 유실 주문은 자동 재주문하지 않고 `UNKNOWN`으로 둔다.
- 주문 전 계좌, 거래소, 종목, 수량, 가격, 세션 및 일일 한도를 검증한다.
- 체결 통보를 기준으로 주문 상태를 `SUBMITTED → PARTIAL → FILLED`로 갱신한다.
- 로그에는 계좌번호 전체, App Secret, 접근 토큰을 남기지 않는다.

키움 미국주식 매수 주문 명세:

<https://openapi.kiwoom.com/m/guide/apiguide?jobTp=FS_JOB_TP&jobTpCode=38>

## 5. Windows에서 하지 않을 작업

권장 구성에서는 다음 작업을 Windows에 추가하지 않는다.

- 미국 종목 선정 및 전략 판단
- PostgreSQL 직접 저장
- 전략별 평균가와 손익 계산
- 뉴스와 장전 전략 생성
- 웹 UI 제공
- 실계좌 주문 활성화

이 기능은 Mac 자동매매 엔진과 NAS UI/DB의 책임이다. Windows는 국내 OCX 브리지 또는
선택적인 미국 브로커 게이트웨이 역할만 맡는다.

## 6. 검증 절차

### 필수 검증

1. Windows 재부팅 후 국내 OCX 로그인과 브리지 자동 시작을 확인한다.
2. Mac에서 브리지 `hello`를 받고 `kiwoom_connected=true`인지 확인한다.
3. 장중 체결 메시지의 `sequence`가 증가하는지 확인한다.
4. 네트워크를 30초 끊었다가 복구해 자동 재연결되는지 확인한다.
5. 잘못된 토큰 연결이 거절되는지 확인한다.
6. `dropped_count`와 sequence gap이 0인지 확인한다.

### 미국 브리지 선택 검증

1. 반드시 모의 도메인으로 AAPL 시세를 조회한다.
2. `ND:AAPL` WebSocket 등록 후 실시간 체결을 확인한다.
3. NASDAQ, NYSE, AMEX에서 각각 한 종목씩 조회한다.
4. 구독 종목 교체 후 제거된 종목의 이벤트가 더 이상 오지 않는지 확인한다.
5. 연결을 강제로 종료하고 재연결 및 재구독을 확인한다.
6. 주문 스위치가 꺼진 상태에서 주문 요청이 거절되는지 확인한다.
7. 주문 기능을 켠 뒤에는 1주 모의 지정가 주문으로 접수·취소·체결 동기화를 검증한다.
8. 같은 `paper_trade_id`를 두 번 보내도 주문이 한 번만 접수되는지 확인한다.

## 7. Mac 개발자에게 전달할 항목

- Windows 브리지 사설 IP와 포트
- 브리지 프로토콜 버전
- 지원 capability 목록
- 인증 토큰 파일 자체가 아닌 토큰의 안전한 전달 방법
- 테스트 가능한 종목과 거래소 코드
- `hello`, `heartbeat`, `trade`, `subscribed`, `error` 샘플 메시지
- 자동 시작 작업 이름과 로그 경로
- 장애 발생 시 확인할 Windows 이벤트 로그 위치

App Key, App Secret, 접근 토큰 및 계좌 비밀번호는 전달 문서에 포함하지 않는다.

## 8. 완료 기준

Windows 필수 작업의 완료 기준은 다음과 같다.

- 국내 브리지가 재부팅 후 자동 기동한다.
- Mac 수집기가 인증 후 30개 이상 국내 종목을 구독한다.
- 장중 체결, heartbeat, 구독 교체가 정상이다.
- 30초 이내 네트워크 장애에서 자동 복구한다.
- 인증정보가 로그와 소스 저장소에 노출되지 않는다.

미국 브리지 선택 작업은 세 거래소의 실시간 시세, 재연결, 구독 교체 및 모의 1주 주문의
접수·취소·체결 동기화까지 통과해야 완료로 본다.
