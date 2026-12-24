//! Real-time data against a mock server.

mod common;

use std::time::Duration;

use aes::cipher::{BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};
use base64::{Engine, engine::general_purpose::STANDARD};
use cex_core::{
    ErrorKind, EventStream, GapReason, InstrumentId, MarketChannel, MarketEvent, MarketStream,
    OrderEvent, OrderEvents, OrderStatus, Side,
};
use cex_kis::{Environment, Kis};
use cex_testkit::mock::{MockRequest, MockServer, MockSocket, Reply};
use common::{config, ok, samsung, venue};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::time::timeout;

const KEY: &str = "abcdefghijklmnopqrstuvwxyz012345";
const IV: &str = "0123456789abcdef";
const HISTORY: &str = "/uapi/domestic-stock/v1/trading/inquire-daily-ccld";

async fn server() -> MockServer {
    venue(|request| match request.path.as_str() {
        "/oauth2/Approval" => {
            let body: Value = serde_json::from_str(&request.body).unwrap();
            assert_eq!(body["secretkey"], "app-secret");
            Reply::new(200, r#"{"approval_key":"approval"}"#)
        }
        HISTORY => {
            let number = request.param("ODNO").unwrap();
            let row = json!({
                "ord_dt": request.param("INQR_STRT_DT").unwrap(), "ord_gno_brno": "91252",
                "odno": number, "orgn_odno": "", "sll_buy_dvsn_cd": "02", "pdno": "005930",
                "ord_qty": "10", "ord_unpr": "70000", "ord_tmd": "100000", "tot_ccld_qty": "4",
                "avg_prvs": "70000", "cncl_yn": "N", "ord_dvsn_cd": "00", "cncl_cfrm_qty": "0",
                "rmn_qty": "6", "rjct_qty": "0", "excg_id_dvsn_Cd": "KRX",
            });
            ok(&format!(r#""output1":[{row}]"#))
        }
        other => panic!("unexpected request to {other}"),
    })
    .await
}

fn client(server: &MockServer) -> Kis {
    Kis::new(stream_config(server)).unwrap()
}

fn stream_config(server: &MockServer) -> cex_kis::Config {
    let mut config = config(server, Environment::Live);
    config.endpoints.stream = server.url().replace("http:", "ws:");
    config.hts_id = Some("user".into());
    config.timeout = Duration::from_secs(5);
    config
}

fn product(code: &str) -> InstrumentId {
    InstrumentId::new(Environment::Live.venue_id(), code)
}

/// Returns type, function and key of the next request.
async fn request(socket: &mut MockSocket) -> (String, String, String) {
    let text = timeout(Duration::from_secs(5), socket.receive()).await;
    let message: Value = serde_json::from_str(&text.unwrap().unwrap()).unwrap();
    assert_eq!(message["header"]["approval_key"], "approval");
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    let input = &message["body"]["input"];
    (
        text(&message["header"]["tr_type"]),
        text(&input["tr_id"]),
        text(&input["tr_key"]),
    )
}

async fn respond(socket: &mut MockSocket, id: &str, key: &str, code: &str) {
    let status = if code == "OPSP0000" { "0" } else { "1" };
    let message = json!({
        "header": {"tr_id": id, "tr_key": key, "encrypt": "N"},
        "body": {"rt_cd": status, "msg_cd": code, "msg1": "message",
            "output": {"iv": IV, "key": KEY}},
    });
    socket.send(message.to_string()).await;
}

/// Confirms so many subscriptions and returns their keys.
async fn confirm(socket: &mut MockSocket, count: usize) -> Vec<String> {
    let mut keys = Vec::new();
    for _ in 0..count {
        let (kind, id, key) = request(socket).await;
        assert_eq!(kind, "1");
        respond(socket, &id, &key, "OPSP0000").await;
        keys.push(key);
    }
    keys.sort();
    keys
}

async fn next<T>(events: &mut EventStream<T>) -> T {
    timeout(Duration::from_secs(5), events.next())
        .await
        .expect("an event must arrive")
        .expect("the stream must go on")
        .unwrap()
}

fn trade(code: &str, price: &str) -> String {
    let mut fields = vec!["0"; 47];
    (fields[0], fields[1], fields[2]) = (code, "093001", price);
    (fields[12], fields[21], fields[33]) = ("7", "1", "20261224");
    fields.join("^")
}

fn price(event: MarketEvent) -> String {
    match event {
        MarketEvent::Trade(trade) => trade.price.to_string(),
        other => panic!("{other:?}"),
    }
}

async fn trades(client: &Kis, codes: &[&str]) -> EventStream<MarketEvent> {
    let ids: Vec<_> = codes.iter().map(|code| product(code)).collect();
    let events = client.market_events(&ids, &[MarketChannel::Trades]);
    events.await.unwrap()
}

/// Opens a stream of trades of Samsung.
async fn opened(server: &MockServer, client: &Kis) -> (EventStream<MarketEvent>, MockSocket) {
    let serve = async {
        let mut socket = server.accept().await;
        confirm(&mut socket, 1).await;
        socket
    };
    tokio::join!(trades(client, &["005930"]), serve)
}

#[tokio::test]
async fn reads_trades_in_batches() {
    let server = server().await;
    let client = client(&server);
    let (mut events, mut socket) = opened(&server, &client).await;
    let batch = format!("{}^{}", trade("005930", "70000"), trade("005930", "70100"));
    socket.send(format!("0|H0STCNT0|002|{batch}")).await;
    let MarketEvent::Trade(first) = next(&mut events).await else {
        panic!("expected a trade");
    };
    assert_eq!(first.instrument, samsung());
    assert_eq!(
        (first.qty.to_string(), first.taker),
        ("7".into(), Some(Side::Buy))
    );
    assert_eq!(first.time.0, 1_798_072_201_000);
    assert_eq!(price(next(&mut events).await), "70100");
}

#[tokio::test]
async fn reads_books() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        confirm(&mut socket, 1).await;
        let mut fields = vec!["0".to_owned(); 63];
        fields[0] = "005930".into();
        fields[1] = "093001".into();
        // The tenth level is empty.
        for level in 0..9 {
            fields[3 + level] = (70_100 + level * 100).to_string();
            fields[13 + level] = (70_000 - level * 100).to_string();
            fields[23 + level] = (level + 1).to_string();
            fields[33 + level] = (level + 11).to_string();
        }
        socket
            .send(format!("0|H0STASP0|001|{}", fields.join("^")))
            .await;
        socket
    };
    let ids = [samsung()];
    let (events, _socket) = tokio::join!(client.market_events(&ids, &[MarketChannel::Book]), serve);
    let MarketEvent::Book(book) = next(&mut events.unwrap()).await else {
        panic!("expected a book");
    };
    assert_eq!((book.asks.len(), book.bids.len()), (9, 9));
    let level = |level: &cex_core::Level| (level.price.to_string(), level.qty.to_string());
    assert_eq!(level(&book.asks[0]), ("70100".into(), "1".into()));
    assert_eq!(level(&book.bids[1]), ("69900".into(), "12".into()));
}

/// The venue allows one connection per app key.
#[tokio::test]
async fn shares_one_connection() {
    let server = server().await;
    let client = client(&server);
    let (mut first, mut socket) = opened(&server, &client).await;
    // Only what is new is requested.
    let clone = client.clone();
    let (mut second, keys) = tokio::join!(
        trades(&clone, &["005930", "000660", "000660"]),
        confirm(&mut socket, 1)
    );
    assert_eq!(keys, ["000660"]);
    for code in ["005930", "000660"] {
        let data = trade(code, "100");
        socket.send(format!("0|H0STCNT0|001|{data}")).await;
    }
    next(&mut first).await;
    next(&mut second).await;
    let MarketEvent::Trade(other) = next(&mut second).await else {
        panic!("expected a trade");
    };
    assert_eq!(other.instrument, product("000660"));
    // Nobody else needs the second product.
    drop(second);
    let (kind, _, key) = request(&mut socket).await;
    assert_eq!((kind.as_str(), key.as_str()), ("2", "000660"));
    respond(&mut socket, "H0STCNT0", "000660", "OPSP0001").await;
    // The first stream got nothing of the second product.
    socket
        .send(format!("0|H0STCNT0|001|{}", trade("005930", "200")))
        .await;
    assert_eq!(price(next(&mut first).await), "200");
    // The last one closes the connection, and another can be opened.
    drop(first);
    while socket.receive().await.is_some() {}
    let (_events, _socket) = opened(&server, &client).await;
}

#[tokio::test]
async fn refuses_too_many_registrations() {
    let server = server().await;
    let client = client(&server);
    let (_events, _socket) = opened(&server, &client).await;
    let ids: Vec<_> = (0..41).map(|n| product(&format!("{n:06}"))).collect();
    let error = client.market_events(&ids, &[MarketChannel::Trades]).await;
    assert_eq!(error.err().unwrap().kind, ErrorKind::Validation);
    let nothing = client.market_events(&[], &[MarketChannel::Trades]).await;
    assert_eq!(nothing.err().unwrap().kind, ErrorKind::Validation);
    let foreign = [InstrumentId::new(Environment::Paper.venue_id(), "005930")];
    let error = client
        .market_events(&foreign, &[MarketChannel::Trades])
        .await;
    assert_eq!(error.err().unwrap().kind, ErrorKind::Validation);
}

/// A refused subscription must not disturb the others.
#[tokio::test]
async fn reports_refused_subscriptions() {
    let server = server().await;
    let client = client(&server);
    let (mut first, mut socket) = opened(&server, &client).await;
    let serve = async {
        let (_, id, key) = request(&mut socket).await;
        respond(&mut socket, &id, &key, "OPSP0008").await;
    };
    let ids = [product("999999")];
    let (result, ()) = tokio::join!(client.market_events(&ids, &[MarketChannel::Trades]), serve);
    let error = result.err().unwrap();
    assert_eq!(error.venue_code.as_deref(), Some("OPSP0008"));
    socket
        .send(format!("0|H0STCNT0|001|{}", trade("005930", "100")))
        .await;
    assert_eq!(price(next(&mut first).await), "100");
}

#[tokio::test]
async fn subscribes_again_after_a_reconnect() {
    let server = server().await;
    let client = client(&server);
    let (mut first, mut socket) = opened(&server, &client).await;
    let (mut second, _) = tokio::join!(trades(&client, &["000660"]), confirm(&mut socket, 1));
    drop(socket);
    for events in [&mut first, &mut second] {
        assert_eq!(next(events).await, gap(GapReason::Disconnected));
    }
    let mut socket = server.accept().await;
    // Another session of the app key is still open.
    let (_, id, key) = request(&mut socket).await;
    respond(&mut socket, &id, &key, "OPSP8996").await;
    let mut socket = server.accept().await;
    assert_eq!(confirm(&mut socket, 2).await, ["000660", "005930"]);
    for events in [&mut first, &mut second] {
        assert_eq!(next(events).await, gap(GapReason::Reconnected));
    }
}

fn gap(reason: GapReason) -> MarketEvent {
    MarketEvent::Gap {
        reason,
        instrument: None,
    }
}

#[tokio::test]
async fn answers_pings_and_reports_garbage() {
    let server = server().await;
    let client = client(&server);
    let (mut events, mut socket) = opened(&server, &client).await;
    let ping = r#"{"header":{"tr_id":"PINGPONG","datetime":"20261224093000"}}"#;
    socket.send(ping).await;
    // The official samples answer with a pong frame.
    let pong = timeout(Duration::from_secs(5), socket.receive_pong()).await;
    assert_eq!(pong.unwrap().unwrap(), ping);
    let short = "0|H0STCNT0|001|005930^093001";
    let uneven = format!("0|H0STCNT0|002|{}", trade("005930", "100"));
    for bad in ["nonsense", short, &uneven] {
        socket.send(bad).await;
        assert_eq!(
            next(&mut events).await,
            gap(GapReason::Undecodable),
            "{bad}"
        );
    }
}

/// Wrong keys end the attempt at once instead of trying forever.
#[tokio::test]
async fn gives_up_without_approval() {
    let refusal = r#"{"error_code":"EGW00103","error_description":"유효하지 않은 AppKey입니다."}"#;
    let server = venue(move |_| Reply::new(403, refusal)).await;
    let result = client(&server)
        .market_events(&[samsung()], &[MarketChannel::Trades])
        .await;
    assert_eq!(result.err().unwrap().kind, ErrorKind::Authentication);
}

fn plain_notice(fields: &[(usize, &str)]) -> String {
    let mut notice = vec![""; 26];
    let defaults = [
        (1, "1234567801"),
        (2, "0000000005"),
        (4, "02"),
        (5, "0"),
        (8, "005930"),
        (9, "0000000004"),
        (10, "000070000"),
        (11, "100001"),
        (12, "0"),
        (13, "2"),
        (14, "2"),
        (15, "91252"),
        (19, "1"),
    ];
    for (index, value) in defaults.iter().chain(fields) {
        notice[*index] = value;
    }
    notice.join("^")
}

fn notice(fields: &[(usize, &str)]) -> String {
    let plain = plain_notice(fields);
    let cipher = cbc::Encryptor::<aes::Aes256>::new_from_slices(KEY.as_bytes(), IV.as_bytes());
    let bytes = cipher
        .unwrap()
        .encrypt_padded_vec::<Pkcs7>(plain.as_bytes());
    format!("1|H0STCNI0|001|{}", STANDARD.encode(bytes))
}

#[tokio::test]
async fn reports_fills_and_order_states() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        assert_eq!(confirm(&mut socket, 1).await, ["user"]);
        socket
    };
    let (events, mut socket) = tokio::join!(client.order_events(), serve);
    let mut events = events.unwrap();
    // Other accounts of the same user.
    socket.send(notice(&[(1, "8765432101")])).await;
    socket.send(notice(&[])).await;
    let OrderEvent::Fill(fill) = next(&mut events).await else {
        panic!("expected a fill");
    };
    assert_eq!(
        (fill.price.to_string(), fill.qty.to_string()),
        ("70000".into(), "4".into())
    );
    assert_eq!(
        (fill.side, fill.order.order_id.as_str()),
        (Side::Buy, "0000000005")
    );
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.reference, fill.order);
    assert_eq!(
        (order.status, order.filled.to_string()),
        (OrderStatus::PartiallyFilled, "4".into())
    );
    // Not a fill, although the quantity field is set: a cancellation. What
    // matters is the state of the original order.
    socket
        .send(notice(&[
            (2, "0000000006"),
            (3, "0000000005"),
            (5, "2"),
            (13, "1"),
            // Received, but not confirmed yet.
            (14, "1"),
        ]))
        .await;
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.reference.order_id.as_str(), "0000000005");
    // Unreadable content, and a notice that anyone could have written.
    let plain = format!("0|H0STCNI0|001|{}", plain_notice(&[]));
    for bad in ["1|H0STCNI0|001|AAAA", &plain] {
        socket.send(bad).await;
        let expected = OrderEvent::Gap(GapReason::Undecodable);
        assert_eq!(next(&mut events).await, expected, "{bad}");
    }
}

#[tokio::test]
async fn order_events_need_the_user() {
    let server = server().await;
    let mut config = config(&server, Environment::Live);
    config.hts_id = None;
    let result = Kis::new(config).unwrap().order_events().await;
    assert_eq!(result.err().unwrap().kind, ErrorKind::Validation);
}

/// The venue confirms the topics of one stream before those of another.
#[tokio::test]
async fn early_streams_hear_of_interruptions() {
    let server = server().await;
    let client = client(&server);
    let first = async {
        let events = trades(&client, &["005930"]).await;
        (events, tokio::time::Instant::now())
    };
    let second = trades(&client, &["000660"]);
    let serve = async {
        let mut socket = server.accept().await;
        for _ in 0..2 {
            let (_, id, key) = request(&mut socket).await;
            if key == "005930" {
                respond(&mut socket, &id, &key, "OPSP0000").await;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(socket);
        let mut socket = server.accept().await;
        confirm(&mut socket, 2).await;
        socket
    };
    let ((mut first, _), _second, _socket) = tokio::join!(first, second, serve);
    assert_eq!(next(&mut first).await, gap(GapReason::Disconnected));
    assert_eq!(next(&mut first).await, gap(GapReason::Reconnected));
}

/// After a reconnect the venue answers for one stream but not for the other.
#[tokio::test]
async fn missing_confirmations_cause_a_reconnect() {
    let server = server().await;
    let mut config = stream_config(&server);
    config.timeout = Duration::from_secs(1);
    let client = Kis::new(config).unwrap();
    let (mut first, mut socket) = opened(&server, &client).await;
    let (mut second, _) = tokio::join!(trades(&client, &["000660"]), confirm(&mut socket, 1));
    drop(socket);
    let mut socket = server.accept().await;
    for _ in 0..2 {
        let (_, id, key) = request(&mut socket).await;
        if key == "005930" {
            respond(&mut socket, &id, &key, "OPSP0000").await;
        }
    }
    // One stream does not wait for the other.
    assert_eq!(next(&mut first).await, gap(GapReason::Disconnected));
    assert_eq!(next(&mut first).await, gap(GapReason::Reconnected));
    let mut socket = server.accept().await;
    confirm(&mut socket, 2).await;
    assert_eq!(next(&mut second).await, gap(GapReason::Disconnected));
    assert_eq!(next(&mut second).await, gap(GapReason::Reconnected));
}

fn history_row(request: &MockRequest, filled: &str, rest: &str) -> String {
    let row = json!({
        "ord_dt": request.param("INQR_STRT_DT").unwrap(), "ord_gno_brno": "91252",
        "odno": "0000000005", "orgn_odno": "", "sll_buy_dvsn_cd": "02", "pdno": "005930",
        "ord_qty": "4", "ord_unpr": "70000", "ord_tmd": "100000", "tot_ccld_qty": filled,
        "avg_prvs": "70000", "cncl_yn": "N", "ord_dvsn_cd": "00", "cncl_cfrm_qty": "0",
        "rmn_qty": rest, "rjct_qty": "0", "excg_id_dvsn_Cd": "KRX",
    });
    format!(r#""output1":[{row}]"#)
}

/// Serves the order history from these filled and remaining quantities, and
/// repeats the last one.
async fn lagging(states: &'static [(&'static str, &'static str)]) -> MockServer {
    let asked = std::sync::atomic::AtomicUsize::new(0);
    venue(move |request| {
        if request.path == "/oauth2/Approval" {
            return Reply::new(200, r#"{"approval_key":"approval"}"#);
        }
        let index = asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (filled, rest) = states[index.min(states.len() - 1)];
        ok(&history_row(request, filled, rest))
    })
    .await
}

/// Sends one notice and returns the event about the state of the order.
async fn state_after(server: &MockServer, notice: String) -> OrderEvent {
    let client = client(server);
    let serve = async {
        let mut socket = server.accept().await;
        confirm(&mut socket, 1).await;
        socket.send(notice).await;
        socket
    };
    let (events, _socket) = tokio::join!(client.order_events(), serve);
    let mut events = events.unwrap();
    loop {
        match next(&mut events).await {
            OrderEvent::Fill(_) => {}
            other => return other,
        }
    }
}

/// A state from before the notice must not pass for the current one.
#[tokio::test]
async fn waits_until_the_history_has_caught_up() {
    let filled = lagging(&[("0", "4"), ("4", "0")]).await;
    let OrderEvent::Update(order) = state_after(&filled, notice(&[])).await else {
        panic!("expected an update");
    };
    assert_eq!(order.status, OrderStatus::Filled);
    let cancel = notice(&[(2, "0000000006"), (3, "0000000005"), (5, "2"), (13, "1")]);
    let canceled = lagging(&[("0", "4"), ("0", "0")]).await;
    let OrderEvent::Update(order) = state_after(&canceled, cancel).await else {
        panic!("expected an update");
    };
    assert_ne!(order.status, OrderStatus::Accepted);
    let stuck = lagging(&[("0", "4")]).await;
    let event = state_after(&stuck, notice(&[])).await;
    assert_eq!(event, OrderEvent::Gap(GapReason::Unresolved));
}

/// The answer to an old request must not end a stream that asked again.
#[tokio::test]
async fn ignores_failed_unsubscribing() {
    let server = server().await;
    let client = client(&server);
    let (mut first, mut socket) = opened(&server, &client).await;
    let serve = async {
        let (_, id, key) = request(&mut socket).await;
        respond(&mut socket, &id, &key, "OPSP0003").await;
        respond(&mut socket, &id, &key, "OPSP0000").await;
        socket
    };
    let (mut second, mut socket) = tokio::join!(trades(&client, &["000660"]), serve);
    for code in ["005930", "000660"] {
        socket
            .send(format!("0|H0STCNT0|001|{}", trade(code, "100")))
            .await;
    }
    assert_eq!(price(next(&mut first).await), "100");
    assert_eq!(price(next(&mut second).await), "100");
}

/// The connection is not protected, so a notice can contain anything.
#[tokio::test]
async fn survives_absurd_quantities() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        confirm(&mut socket, 1).await;
        socket
    };
    let (events, mut socket) = tokio::join!(client.order_events(), serve);
    let mut events = events.unwrap();
    for qty in ["70000000000000000000000000000", "-4", "0"] {
        socket.send(notice(&[(9, qty)])).await;
        let event = next(&mut events).await;
        assert_eq!(event, OrderEvent::Gap(GapReason::Undecodable), "{qty}");
    }
    socket.send(notice(&[(10, "-70000")])).await;
    assert_eq!(
        next(&mut events).await,
        OrderEvent::Gap(GapReason::Undecodable)
    );
    socket.send(notice(&[])).await;
    assert!(matches!(next(&mut events).await, OrderEvent::Fill(_)));
}

/// A repeated or forged notice must not hold back later states for good.
#[tokio::test]
async fn one_wrong_notice_does_not_block_an_order() {
    // The first lookup never sees the 4 shares of the notice.
    let server = lagging(&[("0", "4"), ("0", "4"), ("0", "4"), ("0", "4"), ("1", "3")]).await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        confirm(&mut socket, 1).await;
        socket.send(notice(&[])).await;
        socket
    };
    let (events, mut socket) = tokio::join!(client.order_events(), serve);
    let mut events = events.unwrap();
    assert!(matches!(next(&mut events).await, OrderEvent::Fill(_)));
    assert_eq!(
        next(&mut events).await,
        OrderEvent::Gap(GapReason::Unresolved)
    );
    socket.send(notice(&[(9, "1")])).await;
    assert!(matches!(next(&mut events).await, OrderEvent::Fill(_)));
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
}

/// Only the answer to a request may set the key of the notices.
#[tokio::test]
async fn ignores_keys_that_were_not_requested() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        confirm(&mut socket, 1).await;
        let forged = json!({
            "header": {"tr_id": "H0STCNI0", "tr_key": "user", "encrypt": "N"},
            "body": {"rt_cd": "0", "msg_cd": "OPSP0000", "msg1": "message",
                "output": {"iv": "0000000000000000", "key": "0".repeat(32)}},
        });
        socket.send(forged.to_string()).await;
        socket.send(notice(&[])).await;
        socket
    };
    let (events, _socket) = tokio::join!(client.order_events(), serve);
    let event = next(&mut events.unwrap()).await;
    assert!(matches!(event, OrderEvent::Fill(_)), "{event:?}");
}

/// Without the key no notice can be read, so the topic is not active yet.
#[tokio::test]
async fn waits_for_the_key_of_the_notices() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        let (_, id, key) = request(&mut socket).await;
        let answer = |output: serde_json::Value| {
            json!({
                "header": {"tr_id": id, "tr_key": key, "encrypt": "N"},
                "body": {"rt_cd": "0", "msg_cd": "OPSP0000", "msg1": "message",
                    "output": output},
            })
            .to_string()
        };
        socket.send(answer(serde_json::Value::Null)).await;
        socket
            .send(answer(json!({"iv": "short", "key": KEY})))
            .await;
        socket.send(answer(json!({"iv": IV, "key": KEY}))).await;
        socket.send(notice(&[])).await;
        socket
    };
    let (events, _socket) = tokio::join!(client.order_events(), serve);
    let event = next(&mut events.unwrap()).await;
    assert!(matches!(event, OrderEvent::Fill(_)), "{event:?}");
}

/// A failed query says nothing about the order, so what the notice said still
/// counts.
#[tokio::test]
async fn remembers_notices_when_a_lookup_fails() {
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let server = venue(move |request| {
        if request.path == "/oauth2/Approval" {
            return Reply::new(200, r#"{"approval_key":"approval"}"#);
        }
        // Refused, then a state from before both fills, then the current one.
        let (filled, rest) = match asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed) {
            0 => return Reply::new(200, r#"{"rt_cd":"1","msg_cd":"APBK0001","msg1":"no"}"#),
            1 => ("1", "3"),
            _ => ("2", "2"),
        };
        ok(&history_row(request, filled, rest))
    })
    .await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        confirm(&mut socket, 1).await;
        socket.send(notice(&[(9, "1")])).await;
        socket
    };
    let (events, mut socket) = tokio::join!(client.order_events(), serve);
    let mut events = events.unwrap();
    assert!(matches!(next(&mut events).await, OrderEvent::Fill(_)));
    assert_eq!(
        next(&mut events).await,
        OrderEvent::Gap(GapReason::Unresolved)
    );
    socket.send(notice(&[(9, "1")])).await;
    assert!(matches!(next(&mut events).await, OrderEvent::Fill(_)));
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.filled.to_string(), "2");
}

/// Only the answer to the request itself may bring the key.
#[tokio::test]
async fn ignores_the_key_of_another_registration() {
    let server = server().await;
    let client = client(&server);
    let serve = async {
        let mut socket = server.accept().await;
        let (_, id, key) = request(&mut socket).await;
        let other = json!({
            "header": {"tr_id": id, "tr_key": "someone-else", "encrypt": "N"},
            "body": {"rt_cd": "0", "msg_cd": "OPSP0000", "msg1": "message",
                "output": {"iv": "0".repeat(16), "key": "0".repeat(32)}},
        });
        socket.send(other.to_string()).await;
        respond(&mut socket, &id, &key, "OPSP0000").await;
        socket.send(notice(&[])).await;
        socket
    };
    let (events, _socket) = tokio::join!(client.order_events(), serve);
    let event = next(&mut events.unwrap()).await;
    assert!(matches!(event, OrderEvent::Fill(_)), "{event:?}");
}
