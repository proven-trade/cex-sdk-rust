//! Orders against a mock broker.

mod common;

use cex_core::{
    Amendment, ErrorKind, Lookup, MatchBasis, Order, OrderAck, OrderAmend, OrderEntry, OrderKind,
    OrderQuery, OrderRef, OrderRequest, OrderStatus, OrderTicket, PositionEffect, Side,
    SubmitOutcome, TimeInForce, Timestamp,
};
use cex_kiwoom::{Environment, Exchange, Kiwoom, KiwoomOptions};
use cex_runtime::Clock;
use cex_testkit::conformance;
use common::broker::{Broker, Fault};
use common::{client, config, instrument, korean, samsung, sent};
use serde_json::json;

const DAY: i64 = 86_400_000;

fn now() -> Timestamp {
    Clock::new().now()
}

async fn broker() -> (Broker, Kiwoom) {
    let (date, time) = korean(now());
    let broker = Broker::start(date, time).await;
    let client = client(&broker.server);
    (broker, client)
}

fn buy() -> OrderRequest<KiwoomOptions> {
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

async fn placed(client: &Kiwoom) -> OrderAck {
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
    assert_eq!(ack.order.order_id.as_str(), "0000001");
    assert_eq!(
        sent(&broker.server, "kt10000"),
        [
            json!({"dmst_stex_tp": "KRX", "stk_cd": "005930", "ord_qty": "10", "ord_uv": "70000",
            "trde_tp": "0", "cond_uv": ""})
        ]
    );
    let order = client.order(&ack.order).await.unwrap();
    let change = to_price("70100");
    let ack = accepted(client.amend(&instrument(), &order, change).await);
    assert_eq!(
        sent(&broker.server, "kt10002"),
        [
            json!({"dmst_stex_tp": "KRX", "orig_ord_no": "0000001", "stk_cd": "005930",
            "mdfy_qty": "0", "mdfy_uv": "70100", "mdfy_cond_uv": ""})
        ]
    );
    accepted(client.cancel(&ack.order).await);
    assert_eq!(
        sent(&broker.server, "kt10003"),
        [
            json!({"dmst_stex_tp": "KRX", "orig_ord_no": "0000002", "stk_cd": "005930",
            "cncl_qty": "0"})
        ]
    );
    let request = OrderRequest {
        side: Side::Sell,
        effect: PositionEffect::Reduce,
        kind: OrderKind::Market,
        ..buy()
    };
    accepted(client.place(&instrument(), request).await);
    let body = sent(&broker.server, "kt10001").pop().unwrap();
    assert_eq!(
        (&body["trde_tp"], &body["ord_uv"]),
        (&"3".into(), &"".into())
    );
}

#[tokio::test]
async fn chooses_the_kind() {
    use Exchange::{Krx, Nxt, Sor};
    use TimeInForce::{Day, Fok, Gtc, Ioc, Resting};
    let (broker, client) = broker().await;
    for (market, tif, exchange, code) in [
        (false, Resting, Sor, Some("0")),
        (false, Day, Nxt, Some("0")),
        (false, Ioc, Krx, Some("10")),
        (false, Fok, Krx, Some("20")),
        (false, Gtc, Krx, None),
        (true, Resting, Krx, Some("3")),
        (true, Resting, Nxt, None),
        (true, Ioc, Nxt, Some("13")),
        (true, Fok, Krx, Some("23")),
    ] {
        let mut request = buy();
        if market {
            request.kind = OrderKind::Market;
        }
        request.tif = tif;
        request.options.exchange = exchange;
        let prepared = client.prepare(&instrument(), request);
        let Some(code) = code else {
            assert_eq!(prepared.unwrap_err().kind, ErrorKind::Unsupported);
            continue;
        };
        let prepared = prepared.unwrap();
        let ticket = prepared.ticket().clone();
        let ack = accepted(client.submit(prepared).await);
        let body = sent(&broker.server, "kt10000").pop().unwrap();
        assert_eq!(
            (&body["trde_tp"], &body["dmst_stex_tp"]),
            (&code.into(), &exchange.code().into())
        );
        // The history names the kind instead of its code.
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(order.venue_kind.as_deref(), Some(code));
        assert_eq!(order.tif, ack.effective_tif);
        let (order, _) = found(client.lookup(&ticket).await.unwrap());
        assert_eq!(order.reference, ack.order);
        let count = broker.row_count();
        broker.edit(count, |row| (row.filled, row.rest) = (10, 0));
        broker.edit(count, |row| row.time = "000000".into());
    }
}

#[tokio::test]
async fn refuses_what_it_cannot_do() {
    let (broker, client) = broker().await;
    let mut short = buy();
    (short.side, short.effect) = (Side::Sell, PositionEffect::Open);
    let outcome = client.place(&instrument(), short).await;
    assert_eq!(refused(outcome), ErrorKind::Unsupported);
    let paper = Kiwoom::new(config(&broker.server, Environment::Paper)).unwrap();
    let mut request = buy();
    request.options.exchange = Exchange::Sor;
    let mut product = instrument();
    product.id.venue = Environment::Paper.venue_id();
    let outcome = paper.place(&product, request).await;
    assert_eq!(refused(outcome), ErrorKind::Unsupported);
    let outcome = paper.place(&instrument(), buy()).await;
    assert_eq!(refused(outcome), ErrorKind::Validation);
    assert_eq!(broker.row_count(), 0);
}

/// An order that was accepted must never be sent again.
#[tokio::test]
async fn finds_an_order_whose_response_was_lost() {
    for fault in [
        Fault::LoseResponse,
        Fault::RespondAfter(200, "{"),
        Fault::RespondAfter(200, r#"{"return_code":0,"return_msg":"","ord_no":""}"#),
        Fault::RespondAfter(
            200,
            r#"{"return_code":1,"return_msg":"[1999:예기치 못한 에러]"}"#,
        ),
        Fault::RespondAfter(200, r#"{"return_code":20,"return_msg":"알 수 없는 이유"}"#),
        Fault::RespondAfter(
            200,
            r#"{"return_code":1,"return_msg":"[1507:목록에 없는 코드]"}"#,
        ),
        Fault::RespondAfter(504, "<html>"),
    ] {
        let (broker, client) = broker().await;
        broker.inject(fault);
        let ticket = match client.place(&instrument(), buy()).await {
            SubmitOutcome::Unknown(ticket) => ticket,
            other => panic!("{fault:?}: {other:?}"),
        };
        assert_eq!(broker.row_count(), 1);
        assert_eq!(sent(&broker.server, "kt10000").len(), 1);
        let (order, matched) = found(client.lookup(&ticket).await.unwrap());
        assert_eq!(matched, MatchBasis::Attributes);
        assert_eq!(order.reference.order_id.as_str(), "0000001");
        accepted(client.cancel(&order.reference).await);
    }
}

#[tokio::test]
async fn knows_what_proves_a_refusal() {
    for (body, kind) in [
        (
            r#"{"return_code":2,"return_msg":"[1511:필수 입력 값에 값이 존재하지 않습니다]"}"#,
            ErrorKind::Validation,
        ),
        (
            r#"{"return_code":5,"return_msg":"[1700:허용된 요청 개수를 초과하였습니다]"}"#,
            ErrorKind::RateLimited,
        ),
        (
            r#"{"return_code":3,"return_msg":"[8005:Token이 유효하지 않습니다]"}"#,
            ErrorKind::Authentication,
        ),
        (
            r#"{"return_code":1904,"return_msg":"NXT 거래 불가"}"#,
            ErrorKind::Unsupported,
        ),
    ] {
        let (broker, client) = broker().await;
        broker.inject(Fault::RespondInstead(200, body));
        match client.place(&instrument(), buy()).await {
            SubmitOutcome::Rejected(rejection) => assert_eq!(rejection.0.kind, kind),
            other => panic!("{body}: {other:?}"),
        }
        assert_eq!(sent(&broker.server, "kt10000").len(), 1);
    }
}

#[tokio::test]
async fn does_not_guess_between_equal_orders() {
    let (_broker, client) = broker().await;
    let prepared = client.prepare(&instrument(), buy()).unwrap();
    let ticket = prepared.ticket().clone();
    assert!(matches!(
        client.lookup(&ticket).await.unwrap(),
        Lookup::NotFound
    ));
    accepted(client.submit(prepared).await);
    placed(&client).await;
    match client.lookup(&ticket).await.unwrap() {
        Lookup::Ambiguous(orders) => assert_eq!(orders.len(), 2),
        other => panic!("{other:?}"),
    }
}

/// Every amendment creates a new number.
#[tokio::test]
async fn follows_amendments() {
    let (_broker, client) = broker().await;
    let first = placed(&client).await.order;
    let order = client.order(&first).await.unwrap();
    let second = accepted(client.amend(&instrument(), &order, to_price("70100")).await).order;
    let order = client.order(&second).await.unwrap();
    let third = accepted(client.amend(&instrument(), &order, to_price("70200")).await).order;
    let order = client.order(&first).await.unwrap();
    assert_eq!(
        (order.status, order.replaced_by),
        (OrderStatus::Replaced, Some(second))
    );
    let ticket = OrderTicket::cancel(&first, now());
    let (order, matched) = found(client.lookup(&ticket).await.unwrap());
    assert_eq!((&order.reference, matched), (&third, MatchBasis::ExactId));
    let open = client.open_orders(None).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].reference, third);
    // The number of an order that is gone.
    assert!(matches!(
        client.cancel(&first).await,
        SubmitOutcome::Unknown(_)
    ));
}

#[tokio::test]
async fn amends_only_the_price() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    broker.edit(1, |row| (row.filled, row.rest) = (4, 6));
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(order.average_price.unwrap().to_string(), "70000");
    let less = Amendment {
        qty: "9".parse().unwrap(),
        ..to_price("70100")
    };
    let outcome = client.amend(&instrument(), &order, less).await;
    assert_eq!(refused(outcome), ErrorKind::Unsupported);
    let ack = accepted(client.amend(&instrument(), &order, to_price("70100")).await);
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.qty.to_string(), "6");
}

/// Numbers start again every day, so an old one can mean another order.
#[tokio::test]
async fn never_changes_an_order_of_another_day() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    let routing = ack.order.routing.clone().unwrap();
    let (today, yesterday) = (korean(now()).0, korean(Timestamp(now().0 - DAY)).0);
    for (routing, kind) in [
        (
            Some(routing.replace(&today, &yesterday)),
            ErrorKind::NotFound,
        ),
        (None, ErrorKind::Validation),
    ] {
        let old = OrderRef {
            routing,
            ..ack.order.clone()
        };
        assert_eq!(refused(client.cancel(&old).await), ErrorKind::Validation);
        assert_eq!(client.order(&old).await.unwrap_err().kind, kind);
    }
    assert!(sent(&broker.server, "kt10003").is_empty());
}

#[tokio::test]
async fn derives_the_status() {
    use OrderStatus::{Accepted, Canceled, Expired, Filled, Rejected, Unknown};
    type Edit = fn(&mut common::broker::Row);
    let cases: [(Edit, OrderStatus); 6] = [
        (|_| {}, Accepted),
        (|row| (row.filled, row.rest) = (10, 0), Filled),
        (|row| (row.state, row.rest) = ("거부", 0), Rejected),
        (|row| (row.kind, row.rest) = ("보통(IOC)", 0), Expired),
        (|row| (row.change, row.rest) = ("취소확인", 0), Canceled),
        // Ended, but nothing says how.
        (|row| row.rest = 0, Unknown),
    ];
    for (index, (edit, status)) in cases.into_iter().enumerate() {
        let (broker, client) = broker().await;
        let ack = placed(&client).await;
        broker.edit(1, edit);
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(order.status, status, "case {index}");
    }
}

/// The original order says nothing about its cancellation.
#[tokio::test]
async fn learns_of_a_cancellation_from_its_own_row() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    broker.edit(1, |row| (row.filled, row.rest) = (4, 6));
    accepted(client.cancel(&ack.order).await);
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(
        (order.status, order.filled.to_string()),
        (OrderStatus::Canceled, "4".into())
    );
    // Another spelling, in the name of the order instead.
    broker.edit(2, |row| (row.change, row.name) = ("", "매수취소"));
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.status, OrderStatus::Canceled);
    // A refused cancellation cancels nothing.
    broker.edit(2, |row| row.state = "거부");
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.status, OrderStatus::Unknown);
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
    assert_eq!(
        (fills[0].qty.to_string(), fills[0].price.to_string()),
        ("4".into(), "70000".into())
    );
    let long_ago = Timestamp(now().0 - 100 * DAY);
    let error = client.fills(&samsung(), long_ago).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unsupported);
}

/// Changing an order at the wrong exchange would look like it was gone.
#[tokio::test]
async fn does_not_guess_the_exchange() {
    let (broker, client) = broker().await;
    placed(&client).await;
    broker.edit(1, |row| row.exchange = "통합".into());
    let open = client.open_orders(None).await.unwrap();
    let outcome = client.cancel(&open[0].reference).await;
    assert_eq!(refused(outcome), ErrorKind::Validation);
    broker.edit(1, |row| row.exchange = "NXT".into());
    let open = client.open_orders(Some(&samsung())).await.unwrap();
    accepted(client.cancel(&open[0].reference).await);
}

/// Whether the history shows the duration in the name is not documented.
/// Overlooking an order would invite sending it twice.
#[tokio::test]
async fn finds_immediate_orders_without_their_duration() {
    for (kind, name) in [
        (buy().kind, "보통"),
        (OrderKind::Market, "시장가"),
        (OrderKind::Market, "보통"),
    ] {
        let (broker, client) = broker().await;
        broker.inject(Fault::LoseResponse);
        let request = OrderRequest {
            kind,
            tif: TimeInForce::Ioc,
            ..buy()
        };
        let SubmitOutcome::Unknown(ticket) = client.place(&instrument(), request).await else {
            panic!("the response was lost");
        };
        broker.edit(1, |row| row.kind = name);
        let lookup = client.lookup(&ticket).await.unwrap();
        // A limit order is never a market order.
        let expected = (kind == OrderKind::Market) == (name == "시장가");
        assert_eq!(matches!(lookup, Lookup::Found { .. }), expected, "{name}");
    }
}

/// Whether the original order still shows its quantity is not documented.
#[tokio::test]
async fn believes_a_confirmed_change_more_than_an_old_rest() {
    for filled in [0, 4] {
        let (broker, client) = broker().await;
        let ack = placed(&client).await;
        broker.edit(1, |row| (row.filled, row.rest) = (filled, 10 - filled));
        accepted(client.cancel(&ack.order).await);
        broker.edit(1, |row| row.rest = 10 - filled);
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(order.status, OrderStatus::Canceled);
        // Not confirmed yet.
        broker.edit(2, |row| row.change = "취소");
        let order = client.order(&ack.order).await.unwrap();
        assert_ne!(order.status, OrderStatus::Canceled);
        // Somebody has canceled only a part elsewhere.
        broker.edit(2, |row| {
            (row.change, row.qty, row.confirmed) = ("취소확인", 3, 3)
        });
        broker.edit(1, |row| row.rest = 7 - filled);
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(order.status == OrderStatus::Accepted, filled == 0);
        assert_eq!(order.status == OrderStatus::PartiallyFilled, filled == 4);
    }
}

/// The documentation does not say whether the list includes the number it
/// starts with.
#[tokio::test]
async fn finds_an_order_when_the_list_starts_after_its_number() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    broker.exclude_first_number();
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.reference, ack.order);
}

/// What a partial cancellation leaves is still on the book.
#[tokio::test]
async fn keeps_what_a_partial_cancellation_leaves() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    accepted(client.cancel(&ack.order).await);
    for (requested, confirmed, filled, rest, status) in [
        (3, 3, 0, 10, OrderStatus::Accepted),
        (3, 3, 4, 6, OrderStatus::PartiallyFilled),
        // Less was left than requested.
        (10, 3, 0, 10, OrderStatus::Accepted),
        (3, 0, 0, 10, OrderStatus::Accepted),
        (3, 3, 7, 3, OrderStatus::Canceled),
        (0, 0, 4, 6, OrderStatus::Canceled),
    ] {
        broker.edit(2, |row| (row.qty, row.confirmed) = (requested, confirmed));
        broker.edit(1, |row| (row.filled, row.rest) = (filled, rest));
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(order.status, status, "{requested} {confirmed} {filled}");
    }
}

/// New orders can move others to the next page while it is being fetched.
#[tokio::test]
async fn counts_a_repeated_cancellation_once() {
    let (broker, client) = broker().await;
    let ack = placed(&client).await;
    accepted(client.cancel(&ack.order).await);
    placed(&client).await;
    broker.edit(1, |row| row.rest = 10);
    broker.edit(2, |row| (row.qty, row.confirmed) = (5, 5));
    broker.overlap_pages();
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.status, OrderStatus::Accepted);
}
