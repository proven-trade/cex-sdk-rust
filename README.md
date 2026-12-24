# cex-sdk

암호화폐 거래소와 한국 증권사 API를 같은 방식으로 쓰는 Rust 라이브러리.

| 기관 | 상품 | crate | feature |
|---|---|---|---|
| Binance | USDⓈ-M 무기한 선물 | `cex-binance` | `binance` |
| 한국투자증권(KIS) | 국내 주식·ETF | `cex-kis` | `kis` |
| 키움증권 | 국내 주식·ETF | `cex-kiwoom` | `kiwoom` |
| LS증권 | KRX 주식·ETF | `cex-ls` | `ls` |
| DB금융투자(DB증권) | KRX 주식·ETF | `cex-dbsec` | `dbsec` |
| [암호화폐 거래소 15곳](#현물-시세) | 현물 공개 시세·실시간 구독, 4곳의 지정가 주문 | `cex-spot` 공통 코드와 기관별 crate | 아래 표 참고 |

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

## 현물 시세

현물 15곳에서 `InstrumentCatalog`와 `MarketData`로 종목 목록, 현재가, 호가, 최근 체결, 캔들을 조회한다. API 키는 필요 없다. [Binance 현물·MEXC](#binance-현물mexc-주문)와 [업비트·빗썸](#업비트빗썸-원화-주문)은 지정가 주문과 계좌 조회도 지원한다. 기존 Binance 선물은 `binance` 기능을 그대로 쓴다.

| 기관 | feature | 클라이언트 | 예시 코드 |
|---|---|---|---|
| 업비트 | `upbit` | `upbit::Spot` | `KRW-BTC` |
| 빗썸 | `bithumb` | `bithumb::Spot` | `KRW-BTC` |
| 코인원 (원화) | `coinone` | `coinone::Spot` | `KRW-BTC` |
| 코빗 (Digital X) | `korbit` | `korbit::Spot` | `btc_krw` |
| Binance | `binance-spot` | `binance_spot::Spot` | `BTCUSDT` |
| Bitget | `bitget` | `bitget::Spot` | `BTCUSDT` |
| Bybit | `bybit` | `bybit::Spot` | `BTCUSDT` |
| OKX | `okx` | `okx::Spot` | `BTC-USDT` |
| Coinbase Advanced | `coinbase` | `coinbase::Spot` | `BTC-USD` |
| Kraken | `kraken` | `kraken::Spot` | `XBTUSD` |
| KuCoin | `kucoin` | `kucoin::Spot` | `BTC-USDT` |
| Gate.io | `gateio` | `gateio::Spot` | `BTC_USDT` |
| MEXC | `mexc` | `mexc::Spot` | `BTCUSDT` |
| HTX | `htx` | `htx::Spot` | `btcusdt` |
| Crypto.com | `cryptocom` | `cryptocom::Spot` | `BTC_USDT` |

```rust
use cex_sdk::{Error, InstrumentCatalog, MarketData, upbit};

async fn quote() -> Result<(), Error> {
    let client = upbit::Spot::new(Default::default())?;
    let btc = client.instrument("KRW-BTC").await?;
    let ticker = client.ticker(&btc.id).await?;
    println!("{} {}", btc.id, ticker.last);
    Ok(())
}
```

- `instrument`는 전체 목록에서 해당 코드를 찾는다. 반복 조회할 때는 `id`를 재사용한다. 종목 코드가 같아도 다른 기관이나 상품의 ID를 넣으면 요청 전에 거절한다.
- `SpotInstrument`의 `ticks`, `step`, `min_qty`, `min_notional`은 거래소가 공개한 범위에서 제공한다. 수량 단위가 없거나 지정가의 호가 단위가 없으면 `check`는 오류를 반환한다.
- 호가는 최우선부터, 최근 체결은 최신순, 캔들은 과거순이다. `before`는 캔들 시작 시각 기준이며 해당 시각을 제외한다. 일봉 경계와 조회 상한은 거래소마다 다르다. Kraken과 HTX는 최근 데이터 범위 밖의 과거 조회를 `Unsupported`로 반환한다.
- 기본 설정으로 모든 기관이 활성화된다. 일부만 사용하려면 의존성에 `default-features = false, features = ["upbit", "ls"]`처럼 지정한다.

### 실시간 호가와 체결

현물 15곳에서 `MarketStream`을 지원한다. `market_events`는 요청한 종목과 채널이 모두 확인된 뒤 반환한다. 호가는 매번 새 스냅샷으로 교체한다. 구독 시작과 재연결 시 최근 체결이 반복될 수 있다. 거래소가 제공하는 체결 ID를 종목별로 비교해 중복을 확인한다. `MarketEvent::Gap`이 오면 누락 구간을 REST로 확인한다.

```rust
use cex_sdk::{Error, EventStream, InstrumentId, MarketChannel, MarketEvent, MarketStream, Venue, upbit};

async fn live() -> Result<EventStream<MarketEvent>, Error> {
    let client = upbit::Spot::new(Default::default())?;
    let btc = InstrumentId::new(client.id(), "KRW-BTC");
    client.market_events(&[btc], &[MarketChannel::Book, MarketChannel::Trades]).await
}
```

- Bybit·Kraken·Coinbase는 최우선 매수·매도 호가를 제공한다. Coinbase의 호가는 `ticker`가 갱신될 때 수신한다.
- Binance·Bitget·OKX·Gate.io·KuCoin·MEXC는 5단계, Crypto.com은 10단계다. 나머지 거래소는 각 채널의 기본 깊이를 쓴다.
- Kraken은 REST 종목 목록으로 WebSocket용 코드를 찾는다. HTX의 gzip과 MEXC의 Protobuf 메시지는 어댑터에서 해석한다.

## Binance 현물·MEXC 주문

`binance_spot::Spot`과 `mexc::Spot`은 `AccountRead`, `OrderEntry`, `OrderQuery`를 지원한다. 기본 REST 주소는 **실거래 서버**다. 아래 코드는 HMAC API 키로 미체결 주문만 조회한다.

```rust
use cex_sdk::{Error, InstrumentCatalog, Order, OrderQuery, binance_spot};

async fn pending(key: String, secret: String) -> Result<Vec<Order>, Error> {
    let keys = binance_spot::Credentials::new(key, secret);
    let client = binance_spot::Spot::authenticated(Default::default(), keys)?;
    let pair = client.instrument("BTCUSDT").await?;
    client.open_orders(Some(&pair.id)).await
}
```

- MEXC는 위 코드의 `binance_spot`을 `mexc`로 바꾼다. 클라이언트를 복제하면 서버 시각 동기화와 호출 한도를 공유한다. `buying_power`는 종목 목록에서 확인한 결제 통화의 사용 가능 잔고다.
- 주문은 코인 수량 기준 지정가다. 매수는 `Open`, 매도는 `Reduce`다. 두 거래소 모두 `Resting`과 `Gtc`를 받으며 Binance 현물은 `Ioc`와 `Fok`도 받는다. 시장가, 정정, 개인 실시간 이벤트는 지원하지 않는다.
- `prepare`로 만든 티켓을 전송 전에 저장한다. 응답 유실 시 같은 계좌에서 `lookup`으로 확인한다. [Binance 주문 API](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md)와 [MEXC 주문 API](https://www.mexc.com/api-docs/spot-v3/spot-account-trade/new-order)의 응답 필드가 다르다. MEXC는 접수 응답에 고객 주문 ID가 없을 수 있어 거래소 주문 번호와 주문 조건을 함께 확인한다.
- `fills(&id, since)`는 시작 시각을 포함하며 체결 시각순으로 반환한다. SDK의 조회 범위는 Binance 최근 180일, MEXC 최근 30일이다. 응답이 한 페이지를 채우면 조회 구간을 나눠 다시 읽는다. 한 밀리초에 1,000건 이상이거나 요청이 512페이지를 초과하면 완전한 목록을 보장할 수 없어 오류를 반환한다. [MEXC 주문 조회](https://www.mexc.com/api-docs/spot-v3/spot-account-trade/query-order)는 최대 7일, [체결 이력](https://www.mexc.com/api-docs/spot-v3/spot-account-trade/account-trade-list)은 최근 한 달까지 제공한다.
- `SpotInstrument.limits`에는 거래소가 공시한 지정가 범위, 최대 수량·금액과 매매 방향 제한이 담긴다. 종목을 직접 구조체로 만드는 기존 코드에는 `limits: Default::default()`를 추가한다. 주문에는 `instrument()`로 받은 최신 종목을 사용한다. 실시간 가격 변동에 따른 주문 제한은 거래소가 판단한다.

## 업비트·빗썸 원화 주문

`Spot::authenticated(config, credentials)`로 계좌를 연결한다. 서명한 요청은 설정된 REST 주소로 전송되므로 신뢰하는 주소만 사용한다. 주문을 전송하지 않고 잔액을 확인하는 예시다.

```rust
use cex_sdk::{AccountRead, Error, InstrumentCatalog, Money, upbit};

async fn available(key: String, secret: String) -> Result<Money, Error> {
    let keys = upbit::Credentials::new(key, secret);
    let client = upbit::Spot::authenticated(Default::default(), keys)?;
    let btc = client.instrument("KRW-BTC").await?;
    client.buying_power(&btc.id).await
}
```

- 빗썸은 위 코드에서 `upbit`를 `bithumb`으로 바꾼다. `balances()`의 총액은 사용 가능액과 잠긴 잔고의 합이다. `buying_power`는 수수료 차감 전 결제 통화의 사용 가능액이다.
- [업비트](https://docs.upbit.com/kr/docs/krw-market-info)와 [빗썸](https://support.bithumb.com/hc/ko/articles/51036972377241)의 원화 호가 규칙을 적용한다. `OrderEntry`는 원화 마켓의 지정가 주문만 받는다. 수량은 코인 단위, 매수는 `Open`, 매도는 `Reduce`, 주문 조건은 `Resting` 또는 `Gtc`다.
- `prepare`에서 고객 주문 ID를 만든다. 전송 전에 티켓을 저장하고 응답이 유실되면 같은 계좌에서 `lookup`으로 확인한다. 취소 접수 후에는 `order(&reference)`로 최종 상태를 확인한다.
- `open_orders(Some(&id))`는 대기 주문을 페이지 끝까지 읽는다. `order_fills(&reference)`는 해당 주문의 체결을 조회한다. 종목별 전체 체결 이력과 개인 WebSocket은 지원하지 않는다.

## 주문에서 알아 둘 것

- 주문·정정·취소는 자동으로 다시 보내지 않는다. 결과를 단정할 수 없으면 `Unknown`이다.
- `Lookup::NotFound`는 "지금 안 보인다"는 뜻이지 접수되지 않았다는 보장이 아니다.
- 국내 증권사 네 곳의 현금 주문에는 고객이 정하는 주문 ID가 없다. 종목·방향·가격·수량·시각으로 찾으므로 똑같은 주문이 둘 이상이면 `Ambiguous`다.
- 국내 증권사에서 정정하면 주문번호가 바뀐다. 정정 응답의 번호를 이어서 쓴다. 남은 수량 전체의 가격만 바꿀 수 있다.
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

## LS증권·DB금융투자 설정

- **실전과 모의투자가 REST 주소를 공유한다. 실제 계좌는 앱키가 정한다.** `Environment::Paper`에는 반드시 모의투자 키를 넣는다. SDK의 환경 구분은 종목 ID, 주문 참조와 토큰 캐시를 분리하며, 실전 키를 모의투자 키로 바꾸지 않는다.
- `ls::Ls`와 `dbsec::DbSec`은 종목·시세 조회, 보유 종목(`PositionRead`), KRX 현금 주문·취소(`OrderEntry`), 정정(`OrderAmend`)을 지원한다. 지정가·시장가를 당일 조건으로만 받는다. 신용, NXT, SOR, 실시간 구독 및 개별 체결 이력 조회는 지원하지 않는다.
- LS는 `AccountRead`의 `balances()`에서 현재 예수금과 현금 주문 가능액을 반환한다. `buying_power(&id)`는 계좌 기준 현금 주문 가능액으로 종목별 추가 제한은 포함하지 않는다.
- DB의 `deposit()`은 계좌 예수금을 반환한다. 현금 주문 가능액 조회에는 종목이 필요해 `cash_balance(&id)`와 `buying_power(&id)`를 별도 제공한다. `cash_buy_qty(&stock, price)`는 입력한 지정가에서 증거금률 100%로 매수 가능한 수량이다. [예수금 조회](https://github.com/DBsecurities/dbsec-open-api/blob/main/examples/kr_stock_order/kr_stock_inquire_deposit.py)와 [주문 가능 수량 조회](https://github.com/DBsecurities/dbsec-open-api/blob/main/examples/kr_stock_order/kr_stock_inquire_psbl_quantity.py)의 값은 구분해서 쓴다.
- `order(&order_ref)`와 `open_orders(&instrument_id)`는 각 클라이언트에 있는 당일 조회 메서드다. 별도 체결 목록이 필요한 `OrderQuery`는 구현하지 않았다. 정정·취소 전 당일 잔량을 확인하며, 전일 주문이나 다른 앱키의 주문 참조는 거절한다. 주문을 준비한 앱키와 전송하는 앱키도 같아야 한다.
- 응답이 불명확하면 `Unknown`이다. 같은 앱키로 당일에 `lookup`을 호출한다. 조회 오류나 `NotFound`만 보고 재주문하지 않는다. 종목 목록의 거래 정지 여부와 실계좌 주문 응답 코드는 실서버에서 확인하지 못했다.
- 한 앱키에 클라이언트를 하나 생성하고 복제해 쓴다. 프로세스를 자주 다시 시작하면 `config.store`에 `FileStore`를 지정한다. 토큰 파일은 암호화하지 않으므로 별도의 보호된 디렉터리를 쓴다.

요청 형식은 [LS증권 API 가이드](https://openapi.ls-sec.co.kr/apiservice)와 [DB증권 공식 API 예제](https://github.com/DBsecurities/dbsec-open-api/tree/main/examples)를 참고했다.

## 검증 상태

| | 가짜 서버 | 실서버 |
|---|:---:|:---:|
| Binance 선물 상품·시세·실시간 시세 | O | O |
| Binance 선물 서명 요청, 주문, 개인 이벤트 | O | 미확인 |
| KIS 종목 목록 파일 | O | O |
| KIS 토큰, 시세, 잔고, 주문, 실시간 | O | 미확인 |
| 키움 전체 | O | 미확인 |
| Binance 현물·MEXC 계좌·주문·체결 이력 | O | 미확인 |
| 업비트·빗썸 계좌와 주문 | O | 미확인 |
| 현물 15곳의 공개 WebSocket | 공통 재연결·오류 처리 | 예시 종목 15개의 호가·체결 |
| 현물 15곳의 공개 REST | 현재가 전부, 나머지 일부 | 예시 종목 15개 |
| LS·DB 종목·시세·예수금·주문 가능액·보유 종목·주문·정정·취소·응답 유실 | O | 미확인 |

[현물 예제](crates/sdk/examples/spot_quotes.rs)는 위 표의 종목마다 목록, 현재가, 호가, 최근 체결, 최신·이전 1분봉과 일봉을 조회한다. [증권사 예제](crates/sdk/examples/broker_quotes.rs)는 모의투자 키로 삼성전자 현재가만 조회한다. 두 예제 모두 주문을 보내지 않는다.

```sh
cargo run -p cex-sdk --example spot_quotes
CEX_SPOT_SOAK_SECONDS=75 cargo test -p cex-sdk --test spot_live -- --ignored --test-threads=15
LS_PAPER_APP_KEY=... LS_PAPER_APP_SECRET=... \
    cargo run -p cex-sdk --example broker_quotes -- ls
DBSEC_PAPER_APP_KEY=... DBSEC_PAPER_APP_SECRET=... \
    cargo run -p cex-sdk --example broker_quotes -- dbsec
```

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
