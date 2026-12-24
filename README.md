# cex-sdk

암호화폐 거래소와 한국 증권사 API를 같은 방식으로 쓰는 Rust 라이브러리.

| 기관 | 상품 | crate | feature |
|---|---|---|---|
| Binance | USDⓈ-M 무기한 선물 | `cex-binance` | `binance` |
| 한국투자증권(KIS) | 국내 주식·ETF | `cex-kis` | `kis` |
| 키움증권 | 국내 주식·ETF | `cex-kiwoom` | `kiwoom` |

기관마다 할 수 있는 일을 trait으로 구현한다. trait에 맞춰 쓴 코드는 그 기능이 있는 모든 기관에서 그대로 동작하고, 없는 기능(예: KIS의 레버리지)을 쓰면 컴파일되지 않는다.

> 아직 0.1 이전이다. 가짜 서버로만 검증한 부분이 있으니 [검증 상태](#검증-상태)를 먼저 확인할 것.

```toml
[dependencies]
cex-sdk = { git = "https://github.com/proven-trade/cex-sdk-rust" }
```

```rust
use cex_sdk::{
    Instrument, OrderEntry, OrderRequest, PositionEffect, Price, Qty, Side, SubmitOutcome,
};

async fn buy<V: OrderEntry>(venue: &V, instrument: &V::Instrument, price: Price, qty: Qty) {
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);
    match venue.place(instrument, request).await {
        SubmitOutcome::Accepted(ack) => println!("접수: {}", ack.order.order_id),
        SubmitOutcome::Rejected(rejection) => println!("거절: {}", rejection.0),
        SubmitOutcome::NotSent(error) => println!("보내지 않음: {error}"),
        // 접수됐을 수 있다. 다시 보내기 전에 반드시 조회한다.
        SubmitOutcome::Unknown(ticket) => println!("{:?}", venue.lookup(&ticket).await),
    }
}
```

## 주문에서 알아 둘 것

- 주문·정정·취소는 자동으로 다시 보내지 않는다. 결과를 단정할 수 없으면 `Unknown`이다.
- `Lookup::NotFound`는 "지금 안 보인다"는 뜻이지 접수되지 않았다는 보장이 아니다.
- KIS와 키움에는 고객이 정하는 주문 ID가 없다. 종목·방향·가격·수량·시각으로 찾으므로 똑같은 주문이 둘 이상이면 `Ambiguous`다.
- KIS와 키움은 정정하면 주문번호가 바뀐다. 정정 응답의 번호를 이어서 쓴다. 남은 수량 전체의 가격만 바꿀 수 있다.
- 체결 이벤트는 주문번호로 주문과 맞춘다.

## KIS 설정

- 실전과 모의투자는 앱키와 계좌가 다르다. 환경은 반드시 지정하며 기본값이 없다.
- 토큰을 새로 발급하면 알림톡이 온다. 재시작이 잦으면 `FileStore`를 쓴다.
- 앱키 하나에 `Kis` 하나만 만들고 복제해서 쓴다. 실시간 연결이 앱키당 하나뿐이고 등록은 41건까지다.
- 실시간 연결은 KIS가 암호화 주소를 제공하지 않아 **평문**이다. 체결 통보의 복호화 키도 같은 연결로 온다. 믿을 수 없는 네트워크에서는 REST로 다시 조회한 `OrderEvent::Update`를 기준으로 삼는다.
- 장 상태는 KRX 정규장(09:00–15:30)만 다룬다. 새해 첫 거래일이나 수능일처럼 늦게 여는 날은 구별하지 못한다.

## 키움 설정

- 앱키는 계좌 하나에 묶여 있어 계좌번호를 설정하지 않는다. 키움에 등록한 IP에서만 동작한다.
- 앱키 하나에 `Kiwoom` 하나만 만들고 복제해서 쓴다. 실시간 연결이 계좌당 하나뿐이고 종목은 200개까지다.
- 호출 한도가 기능마다 다르다. 주문은 초당 5건이지만 **주문 조회와 잔고는 초당 1건**이다. 모의투자는 모두 초당 1건이다.
- **주문 거절도 `Unknown`으로 나올 수 있다.** 증거금 부족 같은 거절의 응답 형식이 문서에 없어서, 공식 목록에 있는 오류 코드만 `Rejected`로 본다.
- 휴장일 조회가 없다. 정규장 시간에는 삼성전자가 그날 거래된 것을 확인해야 `Open`이고, 그 전에는 `Unknown`이다.
- `fills`는 하루에 요청 하나를 쓰므로 31일까지만 조회한다. 기간이 길면 `timeout`을 늘린다.

## 검증 상태

| | 가짜 서버 | 실서버 |
|---|:---:|:---:|
| Binance 상품·시세·실시간 시세 | O | O |
| Binance 서명 요청, 주문, 개인 이벤트 | O | 미확인 |
| KIS 종목 목록 파일 | O | O |
| KIS 토큰, 시세, 잔고, 주문, 실시간 | O | 미확인 |
| 키움 전체 | O | 미확인 |

키가 있으면 다음으로 확인할 수 있다. 모두 실제 돈을 쓰지 않는다.

```sh
BINANCE_TESTNET_KEY=... BINANCE_TESTNET_SECRET=... \
    cargo run -p cex-binance --example testnet_order
KIS_PAPER_APP_KEY=... KIS_PAPER_APP_SECRET=... KIS_PAPER_ACCOUNT=12345678 KIS_HTS_ID=... \
    cargo run -p cex-kis --example paper_order
KIWOOM_PAPER_APP_KEY=... KIWOOM_PAPER_APP_SECRET=... \
    cargo run -p cex-kiwoom --example paper_order
```

## 문서

- [새 기관 추가하기](docs/adding-a-venue.md)
- [성능](docs/performance.md)
- [설계](docs/superpowers/specs/2026-12-23-cex-sdk-rust-design.md)

## 라이선스

[Apache-2.0](LICENSE)
