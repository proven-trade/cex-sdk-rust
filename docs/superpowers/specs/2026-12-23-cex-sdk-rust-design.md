# cex-sdk-rust 설계

- 작성일: 2026-12-23
- 상태: 검토 대기
- 표기: **[결정]** 사용자가 정한 것, **[제안]** 작성자가 정한 것(검토 때 바꿀 수 있음), **[확인 필요]** 구현 전에 공식 문서나 실측으로 확정할 것

## 1. 의도

거래소와 증권사 API를 프로젝트마다 새로 연동하지 않도록, 한 번 만들어 계속 가져다 쓰는 Rust **라이브러리**를 만든다. 주된 사용처는 자동매매이며, 봇 자체와 운영 정책은 만들지 않는다. 기준은 다음 세 가지다. **[결정]**

1. **안정성**: SDK가 주문을 중복 전송하지 않고, 결과를 모르면 모른다고 알린다.
2. **성능**: SDK가 사용하는 쪽의 병목이 되지 않는다.
3. **추상화**: 호출하는 코드는 거래 기관이 바뀌어도 그대로 쓰고, 기관별 차이는 숨기지 않고 타입으로 드러낸다.

기존 Go `cex-sdk`는 빠르게 만들면서 거래소마다 비슷한 코드가 반복됐고(로컬 오더북 구현만 15개), 공통 모델이 `Base/Quote` 현물에 묶여 주식을 담을 수 없다.

## 2. 목표와 비목표

### 목표 (첫 버전)

- 별도 레포 [`cex-sdk-rust`](https://github.com/proven-trade/cex-sdk-rust), Rust. **[결정]**
- 기능별 인터페이스(trait) 조합. **[결정]**
- 라이선스는 Apache-2.0. 모든 crate의 `Cargo.toml`에 `license = "Apache-2.0"`를 표기한다. **[결정]**
- Binance USDⓈ-M 선물과 한국투자증권(KIS) 국내주식. **[결정]**
- 같은 호출 코드가 두 기관에서 컴파일되고 동작한다.
- 새 거래 기관은 어댑터 crate 하나를 추가해 붙인다. 추가 절차를 문서로 남긴다.
- KIS는 모의투자, Binance는 테스트넷에서 주문 전체 흐름을 검증한다.

### 비목표 (첫 버전)

- 기존 Go SDK와의 API 호환, Go 바인딩, 기존 봇 이전. Go v1은 그대로 둔다.
- 나머지 거래소와 증권사. 첫 버전 뒤에 하나씩 추가한다. 키움증권은 [별도 계획](../plans/2026-12-24-05-kiwoom.md)으로 추가했다.
- KIS 신용·예약주문, 해외주식, 선물옵션, 채권
- 전략, 백테스트, 손익 계산, 주문 분할
- 주문 상태 저장, 재주문 판단, 종목별 주문 차단, 프로세스 중복 실행 방지, 알림. 모두 사용하는 쪽의 몫이다.
- 여러 프로세스가 한 API 키의 호출 한도를 나눠 쓰는 분산 제한기
- 출금과 자산 이체
- 초저지연(FIX, 커널 우회)

### 이렇게 되면 실패

- 타임아웃된 주문을 SDK가 스스로 다시 보낸다.
- 지원하지 않는 기능이 조용히 무시되거나 기본값으로 대체된다.
- 새 거래 기관을 넣으려고 `core`의 기존 타입을 고쳐야 한다.
- 이벤트가 유실됐는데 사용하는 쪽이 모른다.

## 3. 접근안

| 안 | 내용 | 장단점 |
|---|---|---|
| A. 단일 인터페이스 | 모든 기관이 같은 큰 trait 구현 | 배우기 쉽지만 미지원 기능이 실행 중에야 드러남 |
| **B. 기능별 조합** | 작은 trait를 기관이 지원하는 만큼 구현 | 미지원이 컴파일 오류가 됨. 타입 설계 부담이 있음 |
| C. 상태 관리 엔진 | SDK가 주문·잔고를 모두 관리 | 봇은 단순해지지만 전략 구조가 SDK에 묶임 |

**B를 선택했다. [결정]** 미지원 기능을 컴파일 단계에서 막는 것이 자동매매에 가장 중요하다. C는 라이브러리의 범위를 넘으므로 넣지 않는다.

## 4. 구조 **[제안]**

```text
cex-sdk-rust/
  crates/
    core/      타입, trait, 오류. 네트워크 의존성 없음
    runtime/   HTTP, WebSocket, 호출 제한, 송신 IP, 자격증명, 시계
    book/      공통 로컬 오더북 (동기화 규칙만 기관이 주입)
    binance/   USDⓈ-M 선물 어댑터 + native API
    kis/       국내주식 어댑터 + native API
    testkit/   가짜 거래 기관, 공통 적합성 테스트
    cex-sdk/   사용자가 의존하는 진입점. 기관별 feature
```

의존 방향은 `core ← runtime, book ← 기관 crate ← cex-sdk`이다. 기관 crate끼리는 서로 의존하지 않는다.

기술 선택: `tokio`, `reqwest`(rustls), `tokio-tungstenite`, `serde_json`, `rust_decimal`, `thiserror`, `tracing`, `secrecy`. HTTP와 WebSocket 라이브러리 타입은 공개 API에 노출하지 않아 나중에 교체할 수 있게 한다.

## 5. 공통 모델

### 5.1 기능 trait

```rust
pub trait Venue: Send + Sync {
    type Instrument: Instrument;              // PerpInstrument | EquityInstrument
    type OrderOptions: Default + Send + Sync; // 기관·상품 고유 주문 옵션
    fn id(&self) -> VenueId;
}
pub trait InstrumentCatalog: Venue { /* 상품 목록과 주문 규칙 */ }
pub trait MarketData:        Venue { /* 현재가, 호가, 체결, 캔들 조회 */ }
pub trait MarketStream:      Venue { /* 호가·체결 실시간 구독 */ }
pub trait AccountRead:       Venue { /* 잔고, 매수 가능 금액 */ }
pub trait PositionRead:      Venue { /* 보유 수량 또는 선물 포지션 */ }
pub trait OrderEntry:        Venue { /* place, cancel, lookup */ }
pub trait OrderAmend:        OrderEntry { /* 정정 */ }
pub trait OrderQuery:        Venue { /* 단건, 미체결, 체결 내역 */ }
pub trait OrderEvents:       Venue { /* 내 주문·체결 실시간 이벤트 */ }
pub trait TradingSessions:   Venue { /* 장 상태와 다음 개장 시각 */ }
pub trait PerpSettings:      Venue { /* 레버리지, 마진 모드 */ }
```

| trait | Binance 선물 | KIS 국내주식 |
|---|:---:|:---:|
| InstrumentCatalog, MarketData, MarketStream | O | O |
| AccountRead, PositionRead, OrderQuery | O | O |
| OrderEntry, OrderAmend, OrderEvents | O | O |
| TradingSessions | O (상품별 상태) | O |
| PerpSettings | O | X (컴파일 오류) |

- 비동기 메서드는 `Send` future를 반환한다. 첫 버전은 제네릭(정적 디스패치)만 지원한다. 설정으로 기관을 고르는 봇은 enum으로 분기한다.
- 공통으로 묶을 수 없는 기능은 각 기관 crate의 `native()` 클라이언트로 연다. native 호출도 같은 호출 제한과 인증을 거친다.

### 5.2 상품과 숫자

- `InstrumentId`는 기관과 기관 고유 코드(`BTCUSDT`, `005930`)로 구성한다. 문자열 추측으로 변환하지 않는다.
- `PerpInstrument`: 기초·결제 자산, tick, step, 최소 수량과 금액.
- `EquityInstrument`: 종목코드, 시장, 상품 종류, 가격대별 호가단위 표, 매매 단위, 상·하한가, 거래정지 여부.
- 가격, 수량, 금액은 서로 다른 타입이며 내부는 `rust_decimal`이다. `f64` 변환은 명시적 메서드로만 한다.
- 규칙에 맞지 않는 주문은 반올림하지 않고 전송 전에 거절한다. 맞춤이 필요하면 `floor`, `ceil`, `nearest`를 호출자가 지정한다.
- 상품 규칙이 오래됐을 수 있으므로 갱신 시각을 함께 보관한다. KIS 상·하한가는 거래일이 바뀌면 만료된 것으로 본다.

### 5.3 주문

공통 주문은 방향, 지정가/시장가, 수량, 유효 조건, 포지션 효과로 이뤄진다. **[제안]**

- 유효 조건은 `Resting`, `Gtc`, `Ioc`, `Fok`, `Day`다. `Resting`은 "그 기관의 기본 방식으로 호가창에 남겨 둔다"는 뜻이며 Binance는 GTC, KIS는 당일이다. 실제 적용된 조건은 `OrderAck`에 담아 숨기지 않는다. 두 기관에 같은 코드를 쓸 때는 `Resting`을 쓴다.
- 포지션 효과는 `Open`과 `Reduce`다. Binance의 `Reduce`는 `reduce_only`로 보낸다. KIS 매도는 보유 주식을 파는 `Reduce`만 되고, 매도 `Open`(공매도)은 `Unsupported`다.

 기관이 지원하지 않는 조합은 전송 전에 `Unsupported`로 거절한다. 양방향 모드의 포지션 방향, KRX/NXT/SOR 선택 등은 `OrderOptions`에 둔다. KIS 기본 거래소는 KRX다.

상태는 `Pending → Accepted → PartiallyFilled → Filled | Canceled | Rejected | Expired`이며, 확인할 수 없으면 `Unknown`이다. 취소 요청의 성공 응답은 `CancelAccepted`일 뿐 취소 완료가 아니다.

## 6. 주문 처리 규칙

SDK는 상태를 저장하지 않는다. 결과를 정확히 알려 주고, 확인할 수단을 제공하며, 그다음 행동은 사용하는 쪽이 정한다.

### 6.1 전송 결과

```rust
pub enum SubmitOutcome<T> {
    Accepted(T),
    Rejected(Rejection),    // 기관이 명확히 거절함
    NotSent(SendError),     // 요청이 나가지 않았음이 확실함
    Unknown(OrderTicket),   // 접수됐을 수 있음
}
```

- 주문, 정정, 취소가 모두 이 결과를 쓴다.
- `NotSent`는 로컬 검증 실패, 연결 수립 전 실패, 호출 제한 대기 중 만료에만 쓴다. 요청을 한 바이트라도 썼을 가능성이 있으면 `Unknown`이다.
- 타임아웃, 응답 수신 중 끊김, 해석할 수 없는 응답, 결과를 단정할 수 없는 5xx는 `Unknown`이다. Binance의 503은 문구에 따라 [결과 불명과 확실한 실패가 나뉜다](https://developers.binance.com/docs/derivatives/usds-margined-futures/general-info).
- SDK와 HTTP 라이브러리 어느 쪽도 주문·정정·취소를 자동 재시도하지 않는다. `reqwest`의 기본 재시도도 끈다. 조회만 제한된 횟수로 재시도한다.
- `OrderTicket`은 조회에 필요한 값만 담으며 직렬화할 수 있다. 전송 전에 미리 만들어 받을 수도 있어, 저장이 필요한 쪽은 직접 저장하면 된다.

### 6.2 불명확한 주문 조회

`OrderEntry::lookup(&ticket)`은 한 번 조회해 다음 중 하나를 돌려준다.

```rust
pub enum Lookup {
    Found(Order),
    NotFound,              // 지금은 안 보임. 미접수를 보장하지 않음
    Ambiguous(Vec<Order>), // 후보가 여럿
}
```

- **Binance**: SDK가 항상 `newClientOrderId`를 채우고 그 값으로 조회한다. 미체결 주문 조회에 없다는 이유만으로 `NotFound`로 보지 않는다.
- **KIS**: [공식 현금주문 샘플](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/order_cash/order_cash.py)에 고객이 정하는 주문 ID가 없다. 당일 주문체결 조회에서 종목, 방향, 수량, 가격, 주문구분이 같고 전송 시각 이후인 주문을 찾는다. 같은 계좌에서 똑같은 주문을 냈다면 하나만 찾아도 다른 주문일 수 있으므로, `Found`에 정확한 ID 일치인지 조건 일치인지 표시한다.
- 어떤 티켓으로 조회해도 지금 살아 있는 주문을 돌려준다. KIS처럼 정정 때 새 주문번호가 나오는 기관은 그 번호를 따라간다. 원주문을 번호로 직접 조회하면 `Replaced` 상태와 새 주문번호를 돌려주며, 끝난 주문으로 표시하지 않는다.

### 6.3 이벤트

- 연결이 끊기거나 소비자가 느려 이벤트를 놓치면 `Gap`을 보낸다. 끊긴 즉시 `Disconnected`를, 구독이 다시 확인된 뒤 `Reconnected`를 보낸다. 재연결과 재구독은 SDK가 하고, 놓친 내용의 조회는 사용하는 쪽이 `OrderQuery`로 한다.
- 이벤트에는 기관이 준 주문·체결 번호와 누적 체결 수량을 그대로 담아 중복을 가려낼 수 있게 한다.
- 호가는 최신 값으로 합쳐서 전달할 수 있다. 체결 시세가 유실되면 `Gap`을 알린다.

## 7. 실행 계층

- **송신 IP**: Go판과 같이 요청·연결마다 경로를 고르고, 경로별로 연결 풀을 나눈다. 자격증명에 허용되지 않은 경로는 비밀값을 읽기 전에 거절한다. 재연결도 같은 경로를 쓴다.
- **호출 제한**: 경로·계정별 한도를 rolling window로 관리한다. 취소, 주문, 일반 조회 순으로 우선하며, 조회가 한도를 다 써서 취소를 못 하는 일이 없게 여유분을 남긴다. 대기 시간은 요청 전체 제한 시간에 포함한다.
- **시계**: 만료와 간격은 단조 시계로 잰다. Binance 서명 시각은 서버 시각 차이를 보정한다.
- **보안**: 키, 토큰, 서명, 계좌번호, 서명된 URL은 `Debug`, 오류, 로그에 나오지 않는다. HTTP redirect는 따르지 않는다. 이 레포는 공개 상태이므로 실제 응답을 테스트 자료로 넣을 때 계좌 정보와 식별자를 제거한다.
- **관측**: 기관, 기능, 소요 시간, 결과 분류, 한도 대기 시간, 재연결과 `Gap` 횟수를 `tracing`으로 남긴다.
- **종료**: 연결과 백그라운드 작업을 정리한다. 미체결 주문은 건드리지 않는다.

## 8. 기관별 범위

### 8.1 Binance USDⓈ-M

- 상품 규칙, 호가, 체결, 캔들, mark price, 잔고, 포지션, 주문, 정정, 취소, 미체결, 체결 내역
- 시세·개인 WebSocket, listenKey 연장과 만료 시 재발급, 누락 감지 로컬 오더북
- 레버리지와 마진 모드는 `PerpSettings`로 제공
- native: 조건부(algo) 주문의 생성·조회·취소. 일반 주문과 같은 `SubmitOutcome`과 조회 방식을 쓰며 `clientAlgoId`로 찾는다. **[제안]**
- 단방향 포지션 모드를 기본으로 하고, 양방향은 `OrderOptions`에 포지션 방향을 명시해야 한다.

### 8.2 KIS 국내주식

- 현금 매수·매도, 정정, 취소, 당일 주문·체결, 잔고, 매수 가능 금액
- 현재가, 10단계 호가, 일봉·분봉, 실시간 체결가·호가·체결통보, 종목 정보, 휴장일
- 대상은 주식과 ETF다. ETN과 ELW는 제외한다.
- 주문 수량은 정수 주식 수만 허용한다.

| 제약 | 설계 |
|---|---|
| 접근토큰은 1일 유효, 6시간 안에 다시 발급하면 같은 토큰, 발급 때 알림톡 발송 ([공식 샘플](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/kis_auth.py)) | 동시에 하나만 발급. 만료 전 갱신. 재시작 때 재사용하도록 `TokenStore` 제공(기본 메모리, 선택형 파일은 권한 0600) |
| REST 실전 초당 18건, 모의 1건. WebSocket은 앱키당 1세션, 등록 41건 ([2026-04-20 공지를 인용한 문서](https://github.com/meringue5/KIS_Portfolio_MCP/blob/master/docs/kis-api-rate-limits.md)) **[확인: 2026-12-23 공식 문서]** | 한도는 설정값. 41건을 넘는 구독은 전송 전에 오류. 앱키당 세션 하나를 모든 구독이 공유 |
| 체결통보는 AES로 암호화 | 구독 응답의 키로 복호화. 실패하면 버리지 않고 `Gap` 처리 |
| 실시간 접속 주소가 공식 설정에서 `ws://`(비암호화) | 암호화 주소 지원 여부를 확인하고, 없으면 위험을 문서에 표시 **[확인: 없음. README와 API 문서에 표시]** |
| 휴장일 조회는 1일 1회 권장 | 날짜별 캐시 |
| 모의투자에서 일부 API 미지원 가능 | 공식 문서로 확인한 목록은 KIS 계획 문서에 있음. 실측은 키가 필요해 남음 **[확인 필요]** |

장 시간은 코드에 고정하지 않고 날짜별 일정 데이터로 둔다. KRX는 [2026년 9월 애프터마켓 시행을 추진했고 프리마켓은 2027년 말로 미뤘다](https://www.newspim.com/news/view/20260619000738). 실제 시행 상태는 구현 때 KRX 공지로 확인한다. **[확인: 2026-09-14 시행. 첫 버전은 정규장만 다룸]** 장 상태를 확인할 수 없으면 `Unknown`을 반환하며, SDK가 열렸다고 추측하지 않는다.

`Environment::Live`와 `Environment::Paper` 중 하나를 반드시 지정하며 기본값은 없다. 환경이 다르면 주소, 거래 ID, 토큰 저장 위치도 분리한다.

## 9. 성능 목표 **[제안]**

Linux x86_64 release 빌드 기준이며 네트워크와 호출 제한 대기는 제외한다.

| 구간 | p99 목표 |
|---|---:|
| `place` 호출부터 HTTP 계층에 요청 전달까지 | 100µs 이하 |
| WebSocket 메시지 수신부터 타입 변환 완료까지 | 50µs 이하 |
| 1,000단계 오더북의 변경 1건 반영 | 10µs 이하 |

첫 구현 뒤 벤치마크로 기준값을 기록하고, 이후 10% 넘게 느려지면 조사한다. 목표를 못 맞추면 원인을 측정한 뒤 라이브러리 교체나 목표 조정을 제안한다. 연결은 시작할 때 미리 맺을 수 있게 한다.

## 10. 검증

- **공통 적합성 테스트**: 모든 기관이 같은 테스트를 통과한다. 구현한 trait에 맞춰 적용한다.
- **장애 주입**: 전송 전 끊김, 전송 중 끊김, 접수 후 응답 유실, 늦은 체결, 중복·역순 이벤트, 한도 초과, 토큰 만료. 각 상황에서 주문 요청이 두 번 이상 나가지 않았는지 가짜 서버가 센다.
- **속성 테스트**: 호가단위, 숫자 변환, 주문 상태 전이, 오더북 동기화.
- **컴파일 실패 테스트**: KIS에서 `PerpSettings` 사용이 실제로 막히는지 확인한다.
- **Go판 대조**: Binance 서명과 오더북 복구는 Go 테스트의 입력과 기대값을 옮긴다. Go `feat/v2-production-readiness`의 요청 제한 시간, redirect 차단, 오류 내 비밀값 제거도 반영한다.
- **실환경**: 테스트넷·모의투자에서 접속, 주문, 취소, 재연결을 확인한다. 점검 코드는 `examples/`에 두고 실계정 주문은 자동 테스트에 넣지 않는다.

### 준비물

Binance 테스트넷 API 키, KIS 모의투자 계좌와 앱키, 체결통보용 HTS ID. 11장의 3·4단계 전에 필요하며, 비밀값은 레포에 넣지 않는다.

### 첫 버전 완료 조건

1. 예제 함수 하나가 수정 없이 Binance와 KIS에서 동작한다. 이 예제는 호가 구독 → 지정가 매수(`Resting`, `Open`) → 정정 → 취소 → 재매수 → 체결 확인 → 전량 매도(`Reduce`)를 수행한다. 공매도는 포함하지 않는다.
2. 장애 주입 테스트에서 중복 주문이 0건이고, 모든 불명확한 결과가 `Unknown`으로 드러난다.
3. 테스트넷과 모의투자에서 주문 전체 흐름과 WebSocket 재연결을 확인했다.
4. 9장의 성능 결과가 기록돼 있다.
5. **[확인 필요]** 항목이 모두 해소됐거나 제한 사항으로 문서화됐다.
6. 공개 API 문서, 기관별 사용 예제, 새 기관 추가 안내서가 있다.

## 11. 작업 순서

1. `core` 타입과 trait, `testkit` 가짜 기관. 추상화가 두 상품을 모두 담는지 먼저 확인
2. `runtime`: HTTP, 호출 제한, 송신 IP, WebSocket
3. Binance 조회·시세 → 주문 → 개인 이벤트
4. KIS 인증·조회·시세 → 주문 → 체결통보
5. 장애 주입, 성능 측정, 실환경 점검, 문서

3과 4를 진행하며 `core`를 고쳐야 했던 이유를 기록하고, 두 기관이 끝난 뒤 공통 API를 0.1로 고정한다.

## 12. 구현자에게 맡기는 것

내부 모듈 구성, 버퍼 크기, 재연결 간격, 호출 여유분 비율, CI 구성. 정한 값은 설정으로 바꿀 수 있게 하고 이유를 남긴다.
