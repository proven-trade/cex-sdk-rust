//! Orders against a mock broker.

mod common;

use cex_core::{
    Amendment, EquityInstrument, EquityKind, ErrorKind, Lookup, MatchBasis, Order, OrderAck,
    OrderAmend, OrderEntry, OrderKind, OrderQuery, OrderRef, OrderRequest, OrderStatus,
    OrderTicket, PositionEffect, Qty, Side, SubmitOutcome, TickTable, TimeInForce, Timestamp,
};
use cex_kis::{Environment, Exchange, Kis, KisOptions};
use cex_runtime::Clock;
use cex_testkit::conformance;
use common::broker::{Broker, CHANGE, Fault, HISTORY, ORDER, Row};
use common::{client, config, korean, samsung};

const DAY: i64 = 86_400_000;

fn now() -> Timestamp {
    Clock::new().now()
}

async fn broker() -> (Broker, Kis) {
    let (date, time) = korean(now());
    let broker = Broker::start(date, time).await;
    let client = client(&broker.server);
    (broker, client)
}

fn instrument() -> EquityInstrument {
    let price = |text: &str| text.parse().unwrap();
    EquityInstrument {
        id: samsung(),
        name: "삼성전자".into(),
        market: "KOSPI".into(),
        kind: EquityKind::Stock,
        ticks: TickTable::new(vec![(price("0"), price("100"))]).unwrap(),
        lot: "1".parse().unwrap(),
        price_limits: None,
        halted: false,
        updated_at: Timestamp(0),
    }
}

type Request = OrderRequest<KisOptions>;

fn buy() -> Request {
    let (price, qty) = ("70000.0".parse().unwrap(), "10.0".parse().unwrap());
    OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty)
}

fn accepted<T: std::fmt::Debug>(outcome: SubmitOutcome<T>) -> T {
    match outcome {
        SubmitOutcome::Accepted(value) => value,
        other => panic!("{other:?}"),
    }
}

fn refused<T: std::fmt::Debug>(outcome: SubmitOutcome<T>) -> ErrorKind {
    match outcome {
        SubmitOutcome::NotSent(error) => error.kind,
        other => panic!("expected no request, got {other:?}"),
    }
}

async fn placed(client: &Kis) -> OrderAck {
    accepted(client.place(&instrument(), buy()).await)
}

fn found(lookup: Lookup) -> (Order, MatchBasis) {
    match lookup {
        Lookup::Found { order, matched } => (order, matched),
        other => panic!("{other:?}"),
    }
}

fn to_price(price: &str) -> Amendment {
    Amendment {
        price: price.parse().unwrap(),
        qty: "10".parse().unwrap(),
    }
}

#[tokio::test]
async fn follows_the_shared_contract() {
    let (_broker, client) = broker().await;
    let (price, qty) = ("70000".parse().unwrap(), "3".parse().unwrap());
    conformance::order_lifecycle(&client, &instrument(), price, qty).await;
    let to = "70100".parse().unwrap();
    conformance::amend_lifecycle(&client, &instrument(), price, to, qty).await;
}

#[tokio::test]
async fn sends_what_the_specification_asks_for() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    assert_eq!(ack.effective_tif, Some(TimeInForce::Day));
    assert_eq!(ack.order.order_id.as_str(), "0000000001");
    let sent = broker.server.requests_to("POST", ORDER).pop().unwrap();
    assert_eq!(sent.header("tr_id"), Some("TTTC0012U"));
    let body: serde_json::Value = serde_json::from_str(&sent.body).unwrap();
    let expected = serde_json::json!({
        "CANO": "12345678", "ACNT_PRDT_CD": "01", "PDNO": "005930", "ORD_DVSN": "00",
        "ORD_QTY": "10", "ORD_UNPR": "70000", "EXCG_ID_DVSN_CD": "KRX",
    });
    assert_eq!(body, expected);
}

#[tokio::test]
async fn chooses_the_division_code() {
    use Exchange::{Krx, Nxt, Sor};
    use TimeInForce::{Day, Fok, Gtc, Ioc, Resting};
    let (broker, client) = broker().await;
    for (market, tif, exchange, code) in [
        (false, Resting, Sor, Some("00")),
        (false, Day, Nxt, Some("00")),
        (false, Ioc, Krx, Some("11")),
        (false, Fok, Krx, Some("12")),
        (false, Gtc, Krx, None),
        (true, Resting, Krx, Some("01")),
        (true, Resting, Nxt, None),
        (true, Ioc, Nxt, Some("13")),
        (true, Fok, Krx, Some("14")),
    ] {
        let mut request = buy();
        if market {
            request.kind = OrderKind::Market;
        }
        request.tif = tif;
        request.options.exchange = exchange;
        let outcome = client.place(&instrument(), request).await;
        let Some(code) = code else {
            assert_eq!(refused(outcome), ErrorKind::Unsupported);
            continue;
        };
        accepted(outcome);
        let sent = broker.server.requests_to("POST", ORDER).pop().unwrap();
        let body: serde_json::Value = serde_json::from_str(&sent.body).unwrap();
        assert_eq!(body["ORD_DVSN"], code);
        assert_eq!(body["ORD_UNPR"], if market { "0" } else { "70000" });
    }
}

#[tokio::test]
async fn refuses_short_sales_and_other_mistakes() {
    let (broker, client) = broker().await;
    let mut short = buy();
    short.side = Side::Sell;
    let mut cover = buy();
    cover.effect = PositionEffect::Reduce;
    for request in [short.clone(), cover] {
        let outcome = client.place(&instrument(), request).await;
        assert_eq!(refused(outcome), ErrorKind::Unsupported);
    }
    let mut fraction = buy();
    fraction.qty = "1.5".parse().unwrap();
    let outcome = client.place(&instrument(), fraction).await;
    assert_eq!(refused(outcome), ErrorKind::Validation);
    let paper = Kis::new(config(&broker.server, Environment::Paper)).unwrap();
    let mut elsewhere = instrument();
    elsewhere.id.venue = Environment::Paper.venue_id();
    let mut request = buy();
    request.options.exchange = Exchange::Nxt;
    let outcome = paper.place(&elsewhere, request).await;
    assert_eq!(refused(outcome), ErrorKind::Unsupported);
    assert_eq!(broker.row_count(), 0);
    // Selling holdings is fine.
    short.effect = PositionEffect::Reduce;
    accepted(client.place(&instrument(), short).await);
    let sent = broker.server.requests_to("POST", ORDER).pop().unwrap();
    assert_eq!(sent.header("tr_id"), Some("TTTC0011U"));
}

#[tokio::test]
async fn classifies_refusals() {
    for (status, body, kind) in [
        (
            200,
            r#"{"rt_cd":"7","msg_cd":"APBK0952","msg1":"주문가능금액을 초과"}"#,
            ErrorKind::Venue,
        ),
        (
            500,
            r#"{"rt_cd":"1","msg_cd":"EGW00201","msg1":"초과"}"#,
            ErrorKind::RateLimited,
        ),
        (
            500,
            r#"{"rt_cd":"1","msg_cd":"EGW00215","msg1":"초과"}"#,
            ErrorKind::RateLimited,
        ),
        (
            500,
            r#"{"rt_cd":"1","msg_cd":"EGW00123","msg1":"만료"}"#,
            ErrorKind::Authentication,
        ),
        (
            403,
            r#"{"error_code":"EGW00103","error_description":"AppKey"}"#,
            ErrorKind::Authentication,
        ),
        (
            200,
            r#"{"rt_cd":"1","msg_cd":"OPSQ2001","msg1":"INPUT"}"#,
            ErrorKind::Venue,
        ),
    ] {
        let (broker, client) = broker().await;
        broker.inject(Fault::RespondInstead(status, body));
        match client.place(&instrument(), buy()).await {
            SubmitOutcome::Rejected(rejection) => assert_eq!(rejection.0.kind, kind, "{body}"),
            other => panic!("{body}: {other:?}"),
        }
        assert_eq!(broker.server.requests_to("POST", ORDER).len(), 1);
    }
}

/// The order may exist after each of these, and is sent only once.
#[tokio::test]
async fn unclear_responses_are_unknown_and_recoverable() {
    for fault in [
        Fault::LoseResponse,
        Fault::RespondAfter(200, "<html>"),
        Fault::RespondAfter(200, r#"{"rt_cd":"0","msg_cd":"OK","output":{}}"#),
        Fault::RespondAfter(500, r#"{"rt_cd":"1","msg1":"?"}"#),
        Fault::RespondAfter(502, "bad gateway"),
        Fault::RespondAfter(500, r#"{"rt_cd":"1","msg_cd":"OPSQ2003","msg1":"?"}"#),
        // A blank code says nothing, and an undocumented one of the gateway
        // does not prove that the order went nowhere.
        Fault::RespondAfter(500, r#"{"rt_cd":"1","msg_cd":" ","msg1":"?"}"#),
        Fault::RespondAfter(200, r#"{"rt_cd":"1","msg_cd":"","msg1":"?"}"#),
        Fault::RespondAfter(500, r#"{"rt_cd":"1","msg_cd":"EGW00999","msg1":"?"}"#),
        Fault::RespondAfter(
            500,
            r#"{"rt_cd":"1","msg_cd":"EGW00301","msg1":"직전 거래를 확인"}"#,
        ),
        Fault::RespondAfter(
            500,
            r#"{"rt_cd":"1","msg_cd":"EGW00302","msg1":"직전 거래를 확인"}"#,
        ),
        Fault::RespondAfter(500, r#"{"rt_cd":"1","msg_cd":"EGW00300","msg1":"라우팅"}"#),
        Fault::RespondAfter(500, r#"{"rt_cd":"1","msg_cd":"OPSQ0009","msg1":"수신"}"#),
    ] {
        let (broker, client) = broker().await;
        broker.inject(fault);
        let ticket = match client.place(&instrument(), buy()).await {
            SubmitOutcome::Unknown(ticket) => ticket,
            other => panic!("{fault:?}: {other:?}"),
        };
        assert_eq!(broker.server.requests_to("POST", ORDER).len(), 1);
        let (order, matched) = found(client.lookup(&ticket).await.unwrap());
        assert_eq!(matched, MatchBasis::Attributes);
        assert_eq!(order.reference.order_id.as_str(), "0000000001");
        accepted(client.cancel(&order.reference).await);
    }
}

#[tokio::test]
async fn identical_orders_are_ambiguous() {
    let (_broker, client) = broker().await;
    let prepared = client.prepare(&instrument(), buy()).unwrap();
    let ticket = prepared.ticket().clone();
    assert_eq!(client.lookup(&ticket).await.unwrap(), Lookup::NotFound);
    accepted(client.submit(prepared).await);
    // Different ones do not count.
    let mut other = buy();
    other.qty = "9".parse().unwrap();
    accepted(client.place(&instrument(), other).await);
    found(client.lookup(&ticket).await.unwrap());
    placed(&client).await;
    match client.lookup(&ticket).await.unwrap() {
        Lookup::Ambiguous(orders) => assert_eq!(orders.len(), 2),
        other => panic!("{other:?}"),
    }
}

/// The order from the ticket lives on under a new number.
#[tokio::test]
async fn follows_amended_orders() {
    let (_broker, client) = broker().await;
    let prepared = client.prepare(&instrument(), buy()).unwrap();
    let ticket = prepared.ticket().clone();
    let first = accepted(client.submit(prepared).await).order;
    let mut live = client.order(&first).await.unwrap();
    for price in ["70100", "70200"] {
        let ack = accepted(client.amend(&instrument(), &live, to_price(price)).await);
        live = client.order(&ack.order).await.unwrap();
    }
    assert_eq!(live.reference.order_id.as_str(), "0000000003");
    let replaced = client.order(&first).await.unwrap();
    assert_eq!(replaced.status, OrderStatus::Replaced);
    assert_eq!(
        replaced.replaced_by.unwrap().order_id.as_str(),
        "0000000002"
    );
    for ticket in [
        ticket,
        OrderTicket::amend(&first, to_price("70100"), now()),
        OrderTicket::cancel(&first, now()),
    ] {
        let (order, _) = found(client.lookup(&ticket).await.unwrap());
        assert_eq!(order.reference, live.reference);
        assert_eq!(order.status, OrderStatus::Accepted);
    }
    let open = client.open_orders(None).await.unwrap();
    assert_eq!(open.len(), 1);
    accepted(client.cancel(&live.reference).await);
    let (order, _) = found(
        client
            .lookup(&OrderTicket::cancel(&first, now()))
            .await
            .unwrap(),
    );
    assert_eq!(order.status, OrderStatus::Canceled);
}

/// Amending part of an order would leave the rest at the old price.
#[tokio::test]
async fn amends_only_the_price() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    broker.edit(1, |row| (row.filled, row.rest) = (4, 6));
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(order.average_price.unwrap().to_string(), "70000.5");
    for qty in ["9", "11"] {
        let change = Amendment {
            qty: qty.parse().unwrap(),
            ..to_price("70100")
        };
        let outcome = client.amend(&instrument(), &order, change).await;
        assert_eq!(refused(outcome), ErrorKind::Unsupported);
    }
    let outcome = client.amend(&instrument(), &order, to_price("70150")).await;
    assert_eq!(refused(outcome), ErrorKind::Validation);
    let ack = accepted(client.amend(&instrument(), &order, to_price("70100")).await);
    let sent = broker.server.requests_to("POST", CHANGE).pop().unwrap();
    let body: serde_json::Value = serde_json::from_str(&sent.body).unwrap();
    assert_eq!(
        (&body["ORD_QTY"], &body["ORD_UNPR"]),
        (&"6".into(), &"70100".into())
    );
    assert_eq!(
        client.order(&ack.order).await.unwrap().qty,
        "6".parse::<Qty>().unwrap()
    );
}

/// Numbers start again every day, so an old one can mean another order.
#[tokio::test]
async fn never_changes_an_order_of_another_day() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    let routing = ack.order.routing.clone().unwrap();
    let old = OrderRef {
        routing: Some(routing.replace(&korean(now()).0, &korean(Timestamp(now().0 - DAY)).0)),
        ..ack.order.clone()
    };
    assert_eq!(refused(client.cancel(&old).await), ErrorKind::Validation);
    let mut order = client.order(&ack.order).await.unwrap();
    order.reference = old.clone();
    let outcome = client.amend(&instrument(), &order, to_price("70100")).await;
    assert_eq!(refused(outcome), ErrorKind::Validation);
    assert_eq!(
        client.order(&old).await.unwrap_err().kind,
        ErrorKind::NotFound
    );
    let unknown = OrderRef {
        routing: None,
        ..ack.order
    };
    assert_eq!(
        refused(client.cancel(&unknown).await),
        ErrorKind::Validation
    );
    assert!(broker.server.requests_to("POST", CHANGE).is_empty());
}

#[tokio::test]
async fn derives_the_status() {
    use OrderStatus::{Accepted, Canceled, Expired, Filled, Rejected, Unknown};
    type Edit = fn(&mut Row);
    let cases: [(Edit, OrderStatus); 7] = [
        (|_| {}, Accepted),
        (|row| (row.filled, row.rest) = (10, 0), Filled),
        (|row| (row.canceled, row.rest) = (10, 0), Canceled),
        (|row| (row.rejected, row.rest) = (10, 0), Rejected),
        (|row| (row.division, row.rest) = ("11".into(), 0), Expired),
        // Ended, but nothing says how: perhaps an amendment is still missing.
        (|row| row.rest = 0, Unknown),
        (
            |row| (row.filled, row.canceled, row.rest) = (4, 6, 0),
            Canceled,
        ),
    ];
    for (index, (edit, status)) in cases.into_iter().enumerate() {
        let (broker, client) = broker().await;
        let ack = placed(&client).await;
        broker.edit(1, edit);
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(order.status, status, "case {index}");
        assert_eq!(order.reference, ack.order);
    }
}

/// Day orders do not survive the day, whatever the history still says.
#[tokio::test]
async fn orders_of_earlier_days_have_expired() {
    let yesterday = Timestamp(now().0 - DAY);
    let (date, time) = korean(yesterday);
    let broker = Broker::start(date.clone(), time).await;
    let client = client(&broker.server);
    let mut reference = placed(&client).await.order;
    let routing = reference.routing.unwrap();
    reference.routing = Some(routing.replace(&korean(now()).0, &date));
    let order = client.order(&reference).await.unwrap();
    assert_eq!(order.status, OrderStatus::Expired);
}

#[tokio::test]
async fn sums_up_fills_per_order() {
    let (broker, client) = broker().await;
    let first = placed(&client).await.order;
    placed(&client).await;
    placed(&client).await;
    broker.edit(1, |row| (row.filled, row.rest) = (4, 6));
    broker.edit(3, |row| (row.filled, row.rest) = (10, 0));
    let fills = client.fills(&samsung(), now()).await.unwrap();
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].order, first);
    assert_eq!(fills[0].qty.to_string(), "4");
    assert_eq!(fills[0].price.to_string(), "70000.5");
    let long_ago = Timestamp(now().0 - 100 * DAY);
    let error = client.fills(&samsung(), long_ago).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unsupported);
}

#[tokio::test]
async fn asks_for_one_order_when_that_is_enough() {
    let (broker, client) = broker().await;
    for _ in 0..5 {
        placed(&client).await;
    }
    let last = placed(&client).await.order;
    client.order(&last).await.unwrap();
    assert_eq!(broker.server.requests_to("GET", HISTORY).len(), 1);
}

/// A refused change leaves the order as it was.
#[tokio::test]
async fn ignores_refused_changes() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    let (date, time) = korean(now());
    broker.add(Row {
        date,
        time,
        original: Some(1),
        name: "매수정정",
        exchange: "KRX",
        side: "02".into(),
        division: "00".into(),
        price: "70100".into(),
        qty: 10,
        filled: 0,
        canceled: 0,
        rejected: 10,
        rest: 0,
    });
    for (rest, canceled, status) in [
        (10, 0, OrderStatus::Accepted),
        (0, 10, OrderStatus::Canceled),
    ] {
        broker.edit(1, |row| (row.rest, row.canceled) = (rest, canceled));
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!((order.status, order.replaced_by), (status, None));
        let ticket = OrderTicket::cancel(&ack.order, now());
        let (order, _) = found(client.lookup(&ticket).await.unwrap());
        assert_eq!((order.reference, order.status), (ack.order.clone(), status));
    }
}

/// The documentation shows English names and a blank `cncl_yn`.
#[tokio::test]
async fn recognizes_changes_without_korean_names() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    accepted(client.cancel(&ack.order).await);
    for name in ["BUY CANCEL", "", "BUY"] {
        broker.edit(2, |row| row.name = name);
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(
            (order.status, order.replaced_by),
            (OrderStatus::Canceled, None)
        );
        let ticket = OrderTicket::cancel(&ack.order, now());
        let (order, _) = found(client.lookup(&ticket).await.unwrap());
        assert_eq!(order.reference, ack.order, "{name}");
    }
    // Only an amendment can rest on the book or be changed itself.
    let ack = placed(&client).await;
    let order = client.order(&ack.order).await.unwrap();
    let second = accepted(client.amend(&instrument(), &order, to_price("70100")).await);
    broker.edit(4, |row| row.name = "");
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.replaced_by, Some(second.order.clone()));
    let order = client.order(&second.order).await.unwrap();
    let third = accepted(client.amend(&instrument(), &order, to_price("70200")).await);
    broker.edit(5, |row| row.name = "");
    let ticket = OrderTicket::cancel(&ack.order, now());
    let (order, _) = found(client.lookup(&ticket).await.unwrap());
    assert_eq!(order.reference, third.order);
}

/// Changing an order at the wrong exchange would look like it was gone.
#[tokio::test]
async fn does_not_guess_the_exchange() {
    let (broker, client) = broker().await;
    placed(&client).await;
    broker.edit(1, |row| row.exchange = "");
    let open = client.open_orders(None).await.unwrap();
    assert_eq!(
        refused(client.cancel(&open[0].reference).await),
        ErrorKind::Validation
    );
    broker.edit(1, |row| row.exchange = "NXT");
    let open = client.open_orders(None).await.unwrap();
    accepted(client.cancel(&open[0].reference).await);
    let sent = broker.server.requests_to("POST", CHANGE).pop().unwrap();
    assert!(sent.body.contains("NXT"));
}
