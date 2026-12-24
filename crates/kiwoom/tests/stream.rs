//! Real-time data against a mock venue.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cex_core::{
    ErrorKind, EventStream, GapReason, InstrumentId, MarketChannel, MarketEvent, MarketStream,
    OrderEntry, OrderEvent, OrderEvents, OrderQuery, OrderRequest, OrderStatus, PositionEffect,
    Side, SubmitOutcome,
};
use cex_kiwoom::{Environment, Kiwoom};
use cex_testkit::mock::{MockServer, MockSocket, Reply};
use common::broker::Broker;
use common::{Prefilled, client, config, instrument, korean, samsung, venue};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(5);

async fn server() -> MockServer {
    venue(|id, _, _| panic!("unexpected request to {id}")).await
}

fn quick(server: &MockServer) -> Kiwoom {
    let mut config = config(server, Environment::Live);
    config.timeout = Duration::from_millis(600);
    Kiwoom::new(config).unwrap()
}

fn product(code: &str) -> InstrumentId {
    InstrumentId::new(Environment::Live.venue_id(), code)
}

async fn receive(socket: &mut MockSocket) -> Value {
    let text = timeout(LIMIT, socket.receive()).await.unwrap().unwrap();
    serde_json::from_str(&text).unwrap()
}

async fn answer(socket: &mut MockSocket, name: &str, code: i32) {
    let message = json!({"trnm": name, "return_code": code, "return_msg": "message"});
    socket.send(message.to_string()).await;
}

async fn login(server: &MockServer) -> MockSocket {
    let mut socket = timeout(LIMIT, server.accept()).await.unwrap();
    let message = receive(&mut socket).await;
    assert_eq!(message, json!({"trnm": "LOGIN", "token": "token"}));
    answer(&mut socket, "LOGIN", 0).await;
    socket
}

/// Returns what a request is about, as `type:item,item`.
async fn registration(socket: &mut MockSocket, name: &str) -> String {
    let message = receive(socket).await;
    assert_eq!(message["trnm"], name, "{message}");
    assert_eq!(message["grp_no"], "1");
    if name == "REG" {
        // Without this, earlier registrations would end.
        assert_eq!(message["refresh"], "1");
    }
    let groups = message["data"].as_array().unwrap().iter().map(|group| {
        let list = |name: &str| {
            let list = group[name].as_array().unwrap().iter();
            let list: Vec<_> = list.map(|one| one.as_str().unwrap()).collect();
            list.join(",")
        };
        format!("{}:{}", list("type"), list("item"))
    });
    groups.collect::<Vec<_>>().join(" ")
}

async fn confirm(socket: &mut MockSocket, expected: &str) {
    assert_eq!(registration(socket, "REG").await, expected);
    answer(socket, "REG", 0).await;
}

async fn next<T>(events: &mut EventStream<T>) -> T {
    timeout(LIMIT, events.next())
        .await
        .expect("an event must arrive")
        .expect("the stream must go on")
        .unwrap()
}

fn real(kind: &str, item: &str, values: Value) -> String {
    let data = json!([{"type": kind, "name": "이름", "item": item, "values": values}]);
    json!({"trnm": "REAL", "data": data}).to_string()
}

fn trade(code: &str, price: &str) -> String {
    real(
        "0B",
        code,
        json!({"20": "093001", "10": price, "15": "-7", "9081": "1"}),
    )
}

fn price(event: MarketEvent) -> String {
    match event {
        MarketEvent::Trade(trade) => trade.price.to_string(),
        other => panic!("{other:?}"),
    }
}

async fn trades(
    client: &Kiwoom,
    codes: &[&str],
) -> Result<EventStream<MarketEvent>, cex_core::Error> {
    let ids: Vec<_> = codes.iter().map(|code| product(code)).collect();
    client.market_events(&ids, &[MarketChannel::Trades]).await
}

#[tokio::test]
async fn reads_trades_and_books() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = login(&server).await;
        confirm(&mut socket, "0B:005930 0D:005930").await;
        socket.send(trade("005930", "-20800")).await;
        let mut book = serde_json::Map::new();
        book.insert("21".into(), "165207".into());
        for level in 0..10 {
            let value = |used: &str| {
                if level < 2 {
                    used.to_owned()
                } else {
                    "0".into()
                }
            };
            book.insert(
                (41 + level).to_string(),
                value(&format!("+{}", 20800 + level * 50)).into(),
            );
            book.insert((61 + level).to_string(), value("82").into());
            book.insert(
                (51 + level).to_string(),
                value(&format!("-{}", 20700 - level * 50)).into(),
            );
            book.insert((71 + level).to_string(), value("5").into());
        }
        // Text that needs unescaping in a field nobody asked for.
        book.insert("302".into(), "삼\"성".into());
        socket.send(real("0D", "005930", Value::Object(book))).await;
        socket
    };
    let channels = [MarketChannel::Trades, MarketChannel::Book];
    let ids = [samsung()];
    let (events, _socket) = tokio::join!(client.market_events(&ids, &channels), serve);
    let mut events = events.unwrap();
    let MarketEvent::Trade(trade) = next(&mut events).await else {
        panic!("expected a trade");
    };
    assert_eq!(
        (trade.price.to_string(), trade.qty.to_string()),
        ("20800".into(), "7".into())
    );
    assert_eq!(
        (trade.taker, trade.instrument),
        (Some(Side::Sell), samsung())
    );
    let MarketEvent::Book(book) = next(&mut events).await else {
        panic!("expected a book");
    };
    assert_eq!((book.asks.len(), book.bids.len()), (2, 2));
    assert_eq!(book.asks[1].price.to_string(), "20850");
    assert_eq!(book.bids[1].price.to_string(), "20650");
    assert!(book.time.is_some());
}

#[tokio::test]
async fn returns_pings_unchanged() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = login(&server).await;
        let ping = r#"{"trnm":"PING", "x":1}"#;
        // Also while a registration is waiting for its answer.
        assert_eq!(registration(&mut socket, "REG").await, "0B:005930");
        socket.send(ping).await;
        assert_eq!(socket.receive().await.as_deref(), Some(ping));
        answer(&mut socket, "REG", 0).await;
        socket
    };
    let (events, _socket) = tokio::join!(trades(&client, &["005930"]), serve);
    drop(events.unwrap());
}

/// The venue allows one connection per account, and its answers do not say
/// what they are about.
#[tokio::test]
async fn shares_one_connection_and_asks_one_by_one() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = login(&server).await;
        confirm(&mut socket, "0B:005930").await;
        socket
    };
    let (first, mut socket) = tokio::join!(trades(&client, &["005930"]), serve);
    let mut first = first.unwrap();
    let serve = async {
        // Only what is new.
        assert_eq!(registration(&mut socket, "REG").await, "0B:000660");
        let early = timeout(Duration::from_millis(100), socket.receive()).await;
        assert!(early.is_err(), "must wait for the answer, got {early:?}");
        answer(&mut socket, "REG", 0).await;
        confirm(&mut socket, "0B:035720").await;
    };
    let both = async {
        let second = trades(&client, &["005930", "000660"]);
        let third = trades(&client, &["035720"]);
        tokio::join!(second, third)
    };
    let ((second, third), ()) = tokio::join!(both, serve);
    let (mut second, mut third) = (second.unwrap(), third.unwrap());
    for code in ["005930", "000660", "035720"] {
        socket.send(trade(code, &format!("+{}", &code[2..]))).await;
    }
    assert_eq!(price(next(&mut first).await), "5930");
    assert_eq!(price(next(&mut second).await), "5930");
    assert_eq!(price(next(&mut second).await), "660");
    assert_eq!(price(next(&mut third).await), "5720");
    drop(second);
    assert_eq!(registration(&mut socket, "REMOVE").await, "0B:000660");
    answer(&mut socket, "REMOVE", 0).await;
    drop((first, third));
    let end = async { while socket.receive().await.is_some() {} };
    timeout(LIMIT, end).await.unwrap();
}

#[tokio::test]
async fn subscribes_again_after_a_reconnect() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = login(&server).await;
        confirm(&mut socket, "0B:005930").await;
        socket
    };
    let (events, socket) = tokio::join!(trades(&client, &["005930"]), serve);
    let mut events = events.unwrap();
    drop(socket);
    let gap = |reason| MarketEvent::Gap {
        reason,
        instrument: None,
    };
    assert_eq!(next(&mut events).await, gap(GapReason::Disconnected));
    let mut socket = login(&server).await;
    confirm(&mut socket, "0B:005930").await;
    assert_eq!(next(&mut events).await, gap(GapReason::Reconnected));
    socket.send(trade("005930", "+1")).await;
    assert_eq!(price(next(&mut events).await), "1");
}

/// One bad product must not end the streams of the others.
#[tokio::test]
async fn finds_out_which_product_was_refused() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = login(&server).await;
        // Both are waiting when the connection opens.
        assert_eq!(registration(&mut socket, "REG").await, "0B:005930,999999");
        answer(&mut socket, "REG", 1).await;
        confirm(&mut socket, "0B:005930").await;
        assert_eq!(registration(&mut socket, "REG").await, "0B:999999");
        answer(&mut socket, "REG", 1).await;
        socket
    };
    let both = async {
        tokio::join!(
            trades(&client, &["005930", "999999"]),
            trades(&client, &["005930"])
        )
    };
    let ((bad, good), mut socket) = tokio::join!(both, serve);
    assert_eq!(bad.err().unwrap().kind, ErrorKind::Venue);
    let mut good = good.unwrap();
    socket.send(trade("005930", "+5")).await;
    assert_eq!(price(next(&mut good).await), "5");
}

#[tokio::test]
async fn limits_the_number_of_products() {
    let server = server().await;
    let client = client(&server);
    let ids: Vec<_> = (0..201)
        .map(|code| product(&format!("{code:06}")))
        .collect();
    let result = client.market_events(&ids, &[MarketChannel::Trades]).await;
    assert_eq!(result.err().unwrap().kind, ErrorKind::Validation);
    let result = client.market_events(&[], &[MarketChannel::Trades]).await;
    assert_eq!(result.err().unwrap().kind, ErrorKind::Validation);
}

/// The token can end before its time, for example because another program has
/// revoked it.
#[tokio::test]
async fn logs_in_with_a_new_token_when_refused() {
    let issued = AtomicUsize::new(0);
    let server = MockServer::start(move |request| {
        assert_eq!(request.path, common::TOKEN);
        common::token(&format!("token{}", issued.fetch_add(1, Ordering::Relaxed)))
    })
    .await;
    // The first token comes from a store, so the client may ask for one.
    let mut config = config(&server, Environment::Live);
    config.tokens = Arc::new(Prefilled::default());
    let client = Kiwoom::new(config).unwrap();
    let serve = async {
        let mut socket = server.accept().await;
        assert_eq!(receive(&mut socket).await["token"], "stored");
        let refusal = json!({"trnm": "LOGIN", "return_code": 805004,
            "return_msg": "토큰이 유효하지 않습니다 CODE=8005"});
        socket.send(refusal.to_string()).await;
        let mut socket = timeout(LIMIT, server.accept()).await.unwrap();
        assert_eq!(receive(&mut socket).await["token"], "token0");
        answer(&mut socket, "LOGIN", 0).await;
        confirm(&mut socket, "0B:005930").await;
        socket
    };
    let (events, _socket) = tokio::join!(trades(&client, &["005930"]), serve);
    drop(events.unwrap());
}

/// Trying again cannot help when the address is not registered.
#[tokio::test]
async fn reports_why_the_login_failed() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        receive(&mut socket).await;
        let refusal =
            json!({"trnm": "LOGIN", "return_code": 3, "return_msg": "인증 실패 CODE=8050"});
        socket.send(refusal.to_string()).await;
        socket
    };
    let (events, _socket) = tokio::join!(trades(&client, &["005930"]), serve);
    let error = events.err().unwrap();
    assert_eq!(
        (error.kind, error.venue_code.as_deref()),
        (ErrorKind::Permission, Some("8050"))
    );
}

#[tokio::test]
async fn does_not_wait_forever_for_answers() {
    let server = server().await;
    let client = quick(&server);
    // Neither login nor registration is answered.
    let (events, _socket) = tokio::join!(trades(&client, &["005930"]), server.accept());
    assert_eq!(events.err().unwrap().kind, ErrorKind::Timeout);
}

#[tokio::test]
async fn connects_again_when_the_login_is_not_answered() {
    let server = server().await;
    let client = quick(&server);
    let serve = async {
        let mut socket = login(&server).await;
        confirm(&mut socket, "0B:005930").await;
        socket
    };
    let (events, socket) = tokio::join!(trades(&client, &["005930"]), serve);
    let mut events = events.unwrap();
    drop(socket);
    next(&mut events).await;
    // The login of the new connection gets no answer, so another one follows.
    let mut silent = timeout(LIMIT, server.accept()).await.unwrap();
    receive(&mut silent).await;
    let mut socket = login(&server).await;
    confirm(&mut socket, "0B:005930").await;
}

fn notice(changes: &[(&str, &str)]) -> String {
    let mut values = json!({
        "9201": "1111111111", "9203": "0000001", "9001": "A005930", "912": "JJ", "913": "접수",
        "302": "삼성전자", "900": "10", "901": "70000", "902": "10", "903": "0",
        "904": "0000000", "905": "+매수", "906": "보통", "907": "2", "908": "094022", "909": "",
        "910": "", "911": "", "914": "", "915": "", "919": "0", "2134": "1", "2135": "KRX",
        "2136": "N",
    });
    for (name, value) in changes {
        values[*name] = (*value).into();
    }
    real("00", "005930", values)
}

async fn watched() -> (Broker, Kiwoom, EventStream<OrderEvent>, MockSocket) {
    let (date, time) = korean(cex_runtime::Clock::new().now());
    let broker = Broker::start(date, time).await;
    let client = client(&broker.server);
    let (price, qty) = ("70000".parse().unwrap(), "10".parse().unwrap());
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);
    let placed = client.place(&instrument(), request).await;
    assert!(matches!(placed, SubmitOutcome::Accepted(_)));
    let serve = async {
        let mut socket = login(&broker.server).await;
        confirm(&mut socket, "00:").await;
        socket
    };
    let (events, socket) = tokio::join!(client.order_events(), serve);
    (broker, client, events.unwrap(), socket)
}

#[tokio::test]
async fn reports_fills_and_updates() {
    let (broker, _client, mut events, mut socket) = watched().await;
    socket.send(notice(&[])).await;
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.status, OrderStatus::Accepted);
    let reference = order.reference;
    broker.edit(1, |row| (row.filled, row.rest) = (4, 6));
    // The total so far is 4, but this execution was 1.
    let fill = [
        ("913", "체결"),
        ("902", "6"),
        ("909", "123"),
        ("910", "70000"),
        ("911", "4"),
        ("914", "69900"),
        ("915", "1"),
    ];
    socket.send(notice(&fill)).await;
    let OrderEvent::Fill(fill) = next(&mut events).await else {
        panic!("expected a fill");
    };
    assert_eq!(fill.order, reference);
    assert_eq!(
        (fill.price.to_string(), fill.qty.to_string()),
        ("69900".into(), "1".into())
    );
    assert_eq!((fill.side, fill.id.as_deref()), (Side::Buy, Some("123")));
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(
        (order.status, order.filled.to_string()),
        (OrderStatus::PartiallyFilled, "4".into())
    );
}

/// The notice about a cancellation has a number of its own.
#[tokio::test]
async fn reports_the_order_that_was_canceled() {
    let (_broker, client, mut events, mut socket) = watched().await;
    let open = { client.open_orders(None).await.unwrap().remove(0) };
    assert!(matches!(
        client.cancel(&open.reference).await,
        SubmitOutcome::Accepted(_)
    ));
    let change = [
        ("9203", "0000002"),
        ("904", "0000001"),
        ("905", "매수취소"),
        ("913", "확인"),
        ("902", "0"),
    ];
    socket.send(notice(&change)).await;
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(
        (order.reference, order.status),
        (open.reference, OrderStatus::Canceled)
    );
    let quiet = timeout(Duration::from_millis(100), events.next()).await;
    assert!(quiet.is_err(), "{quiet:?}");
}

/// Without the quantity of this execution nothing is known for certain.
#[tokio::test]
async fn reports_what_it_cannot_read() {
    let (_broker, _client, mut events, mut socket) = watched().await;
    for message in [
        notice(&[("913", "체결"), ("911", "4"), ("910", "70000")]),
        notice(&[("907", "3")]),
        notice(&[
            ("913", "체결"),
            ("914", "70000"),
            ("915", "79228162514264337593543950335"),
        ]),
        "nonsense".into(),
    ] {
        socket.send(message).await;
        let event = next(&mut events).await;
        assert_eq!(event, OrderEvent::Gap(GapReason::Undecodable));
    }
    // Neither of these concerns the stream.
    socket.send(real("0s", "", json!({"215": "3"}))).await;
    socket
        .send(json!({"trnm": "SYSTEM", "code": "X", "message": "공지"}).to_string())
        .await;
    let quiet = timeout(Duration::from_millis(100), events.next()).await;
    assert!(quiet.is_err(), "{quiet:?}");
}

#[tokio::test]
async fn a_failed_token_request_ends_the_wait() {
    let refusal =
        r#"{"return_code":3,"return_msg":"[8001:App Key와 Secret Key 검증에 실패했습니다]"}"#;
    let server = MockServer::start(move |_| Reply::new(200, refusal)).await;
    let error = trades(&client(&server), &["005930"]).await.err().unwrap();
    assert_eq!(
        (error.kind, error.venue_code.as_deref()),
        (ErrorKind::Authentication, Some("8001"))
    );
}

/// A notice can be faster than the history.
#[tokio::test]
async fn waits_until_the_history_has_caught_up() {
    let (_broker, client, mut events, mut socket) = watched().await;
    let open = client.open_orders(None).await.unwrap().remove(0);
    let change = [
        ("9203", "0000002"),
        ("904", "0000001"),
        ("905", "매수취소"),
        ("913", "확인"),
    ];
    socket.send(notice(&change)).await;
    let early = timeout(Duration::from_millis(200), events.next()).await;
    assert!(early.is_err(), "reported an old state: {early:?}");
    let canceled = client.cancel(&open.reference).await;
    assert!(matches!(canceled, SubmitOutcome::Accepted(_)));
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.status, OrderStatus::Canceled);
}

/// The answer to a request that was given up must not confirm a later one for
/// the same product.
#[tokio::test]
async fn does_not_mistake_an_old_answer() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = login(&server).await;
        confirm(&mut socket, "0B:005930").await;
        socket
    };
    let (first, mut socket) = tokio::join!(trades(&client, &["005930"]), serve);
    let _first = first.unwrap();
    let given_up = timeout(Duration::from_millis(100), trades(&client, &["000660"])).await;
    assert!(given_up.is_err());
    // Otherwise the new stream would simply take over the open request.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(registration(&mut socket, "REG").await, "0B:000660");
    let mut again = Box::pin(trades(&client, &["000660"]));
    let pending = timeout(Duration::from_millis(100), &mut again).await;
    assert!(pending.is_err());
    answer(&mut socket, "REG", 0).await;
    assert_eq!(registration(&mut socket, "REMOVE").await, "0B:000660");
    let early = timeout(Duration::from_millis(100), &mut again).await;
    assert!(early.is_err(), "the product is about to be removed");
    answer(&mut socket, "REMOVE", 0).await;
    let (again, ()) = tokio::join!(again, confirm(&mut socket, "0B:000660"));
    let mut again = again.unwrap();
    socket.send(trade("000660", "+3")).await;
    assert_eq!(price(next(&mut again).await), "3");
}

/// Otherwise one lost answer would keep all later streams from starting.
#[tokio::test]
async fn recovers_from_a_registration_without_an_answer() {
    let server = server().await;
    let client = quick(&server);
    let serve = async {
        let mut socket = login(&server).await;
        confirm(&mut socket, "0B:005930").await;
        socket
    };
    let (first, mut socket) = tokio::join!(trades(&client, &["005930"]), serve);
    let mut first = first.unwrap();
    let serve = registration(&mut socket, "REG");
    let (second, _) = tokio::join!(trades(&client, &["000660"]), serve);
    assert_eq!(second.err().unwrap().kind, ErrorKind::Timeout);
    let mut socket = login(&server).await;
    confirm(&mut socket, "0B:005930").await;
    let serve = confirm(&mut socket, "0B:035720");
    let (third, ()) = tokio::join!(trades(&client, &["035720"]), serve);
    third.map(drop).unwrap();
    for reason in [GapReason::Disconnected, GapReason::Reconnected] {
        let instrument = None;
        assert_eq!(
            next(&mut first).await,
            MarketEvent::Gap { reason, instrument }
        );
    }
}

/// The history answers one request per second, which updates need as well.
#[tokio::test]
async fn updates_do_not_hold_back_other_queries() {
    let (date, time) = korean(cex_runtime::Clock::new().now());
    let broker = Broker::start(date, time).await;
    let mut config = config(&broker.server, Environment::Live);
    config.requests_per_second = None;
    config.timeout = Duration::from_secs(4);
    let client = Kiwoom::new(config).unwrap();
    let (price, qty) = ("70000".parse().unwrap(), "100".parse().unwrap());
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);
    let placed = client.place(&instrument(), request).await;
    assert!(matches!(placed, SubmitOutcome::Accepted(_)));
    let serve = async {
        let mut socket = login(&broker.server).await;
        confirm(&mut socket, "00:").await;
        socket
    };
    let (events, mut socket) = tokio::join!(client.order_events(), serve);
    let _events = events.unwrap();
    let fills = async {
        loop {
            socket.send(notice(&[])).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    let ask = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        client.open_orders(None).await
    };
    let open = tokio::select! {
        open = ask => open,
        () = fills => unreachable!("the loop does not end"),
    };
    assert_eq!(open.unwrap().len(), 1);
}
