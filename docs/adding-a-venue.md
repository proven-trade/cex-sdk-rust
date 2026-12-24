# 새 기관 추가하기

`crates/kiwoom`(국내 증권사)이나 `crates/binance`(서명, 스트림별 연결) 중 비슷한 쪽을 본보기로 삼는다.

## 1. 사실 확인

코드를 쓰기 전에 공식 문서로 다음을 확인하고, 문서에 없는 것은 추측하지 말고 "미확인"으로 적는다.

- 호출 제한의 단위(키, 계좌, IP)와 초과했을 때의 응답
- **접수 여부를 단정할 수 없는 오류 코드.** 이것을 틀리면 중복 주문이 난다.
- 주문을 다시 찾는 방법: 고객 주문 ID가 있는지, 없으면 어떤 조회로 찾는지
- 정정하면 주문번호가 바뀌는지
- 실시간 연결 수와 구독 수 제한
- 테스트 환경에서 빠지는 기능

## 2. crate 만들기

`crates/<기관>`에 만들고 `cex-core`와 `cex-runtime`에만 의존한다. 다른 기관의 crate에는 의존하지 않는다. 국내 증권사는 `cex-krx`, 현물 거래소는 `cex-spot`도 쓴다.

현물의 경우 `crates/coinone`처럼 REST 경로와 응답 변환을 `Exchange`에 구현한다. `cex_spot::Client`가 종목 코드 검증, 호출 제한, 호가 정렬과 캔들 시각 처리를 맡는다. 가격·수량 단위가 공개되지 않은 마켓은 해당 필드를 `None`으로 유지한다.

실시간 호가가 스냅샷이면 `cex_spot::stream::Streaming`을 구현한다. 구독 성공 응답을 종목과 채널별로 확인하거나 첫 스냅샷으로 확인한다. 호가 변경분만 보내는 거래소는 먼저 시퀀스와 누락을 검사해 전체 호가를 복원해야 한다. `Feed::book`에 부분 변경분을 넣으면 나머지 호가가 사라진다.

LS·DB처럼 OAuth 인증과 당일 주문번호를 쓰는 국내 증권사는 `cex_krx::rest::Session`과 `cex_krx::cash::Broker`를 참고한다. 조회용 `query`는 통신 오류 시 재시도하므로 주문·정정·취소에는 반드시 `mutate`를 쓴다.

| 필요한 것 | `cex-runtime`에서 쓸 것 |
|---|---|
| 조회 | `Executor::query` — 실패하면 한 번 더 보낸다 |
| 주문·정정·취소 | `Executor::mutate` — 정확히 한 번 보낸다 |
| 호출 제한 | `Limiter`, `Rule`, `Charge`, `Priority`. 취소를 위한 여유분을 둔다 |
| 주문 결과 | `Failure`와 `outcome` |
| 실시간 연결 | `ws::open`. 연결 하나를 나눠 쓰면 `ws::spawn`과 `feed` |

국내 증권사는 다음을 `cex-krx`에서 가져온다. 특정 증권사의 형식은 `cex-krx`에 넣지 않는다.

| 필요한 것 | `cex-krx`에서 쓸 것 |
|---|---|
| 호가단위, 장 시간, 주문 규칙, 한국 시각 | `ticks`, `session_state`, `check_effect`, `check_amendment`, `Date` |
| 접근 토큰 | `token::{Issuer, Tokens, current}` |
| 당일 주문 이력에서 상태와 주문 찾기 | `history::{Row, Rows}` |
| 하나뿐인 실시간 연결의 공유와 재연결 | `hub::{Connection, Protocol}` |

## 3. trait 구현

`Venue`부터 시작해 기관이 실제로 하는 일의 trait만 구현한다. 지원하지 않는 trait은 구현하지 않는다. 일부 조합만 안 되면 보내기 전에 `ErrorKind::Unsupported`로 거절한다.

지켜야 할 것:

- 응답이 거절을 **증명할 때만** `Failure::Rejected`다. 해석할 수 없는 응답, 코드 없는 오류, 끊긴 연결은 `Failure::Unknown`이다.
- 규칙에 맞지 않는 주문은 반올림하지 않고 거절한다.
- `Resting`이 실제로 무엇이 됐는지 `OrderAck::effective_tif`에 담는다.
- 모르는 상태는 `OrderStatus::Unknown`이다. 비슷한 상태로 바꾸지 않는다.
- 실전과 테스트 환경은 `VenueId`가 달라야 한다. 그래야 서로의 상품과 주문을 거절한다.
- 키, 토큰, 계좌번호, 서명된 URL이 `Debug`, 오류, 로그에 나오지 않게 한다.

## 4. 검증

`cex_testkit::mock::MockServer`로 상태가 있는 가짜 서버를 만들고 다음을 통과시킨다.

- `conformance::order_lifecycle`, 정정이 되면 `amend_lifecycle`
- 접수 뒤 응답 유실: `Unknown`이 되고, `lookup`으로 찾아지며, 주문 요청은 한 번만 나간다
- 재연결: `Disconnected` 뒤 다시 구독하고 `Reconnected`
- `crates/sdk/tests/portable.rs`에 새 기관을 추가한다. 함수 본문을 고쳐야 한다면 추상화가 새는 것이다.

현물 공개 시세는 `crates/sdk/examples/spot_quotes.rs`와 `crates/sdk/tests/spot_live.rs`의 실서버 검사에도 등록한다. 공개 테스트는 키를 읽지 않는다. 주문 계좌가 있는 경우에는 로컬 서버에서 계좌를 바꿔 전송할 때 네트워크 요청이 발생하지 않는지도 검사한다.

마지막으로 테스트 환경에서 도는 예제를 `examples/`에 두고, `crates/sdk`에 feature를, README의 표에 검증 상태를 추가한다.
