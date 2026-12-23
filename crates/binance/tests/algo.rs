//! Conditional orders and mark prices against a mock venue.

mod common;

use cex_binance::{
    AlgoAmount, AlgoId, AlgoKind, AlgoOutcome, AlgoRef, AlgoRequest, AlgoStatus, Environment,
    PositionSide, WorkingPrice,
};
use cex_core::{ClientOrderId, ErrorKind, OrderKind, PositionEffect, Side, Timestamp};
use cex_testkit::mock::{MockServer, Reply};
use common::{TIME, btc, client, fixed, instrument};

const PATH: &str = "/fapi/v1/algoOrder";
const PLACED: &str = r#"{"algoId":2146760,"clientAlgoId":"sl-1","algoType":"CONDITIONAL",
    "orderType":"STOP_MARKET","symbol":"BTCUSDT","side":"SELL","algoStatus":"NEW",
    "triggerPrice":"40000.0"}"#;

fn by_id(id: i64) -> AlgoRef {
    AlgoRef {
        venue: Environment::Testnet.venue_id(),
        id: AlgoId::Id(id),
    }
}

fn stop() -> AlgoRequest {
    let mut request = AlgoRequest::new(
        AlgoKind::Stop,
        Side::Sell,
        "40000.0".parse().unwrap(),
        AlgoAmount::ClosePosition,
    );
    request.client_algo_id = Some(ClientOrderId::new("sl-1"));
    request
}

#[tokio::test]
async fn translates_requests() {
    let qty = AlgoAmount::Qty("0.010".parse().unwrap());
    let with = |change: &dyn Fn(&mut AlgoRequest)| {
        let mut request = stop();
        change(&mut request);
        request
    };
    let cases = [
        (
            stop(),
            "algoType=CONDITIONAL&symbol=BTCUSDT&side=SELL&type=STOP_MARKET&triggerPrice=40000.0\
             &workingType=CONTRACT_PRICE&closePosition=true&clientAlgoId=sl-1&",
        ),
        (
            with(&|r| {
                r.kind = AlgoKind::TakeProfit;
                r.order = OrderKind::Limit("40000.1".parse().unwrap());
                r.amount = qty;
                r.working = WorkingPrice::Mark;
            }),
            "&type=TAKE_PROFIT&triggerPrice=40000.0&workingType=MARK_PRICE&quantity=0.010\
             &reduceOnly=true&price=40000.1&timeInForce=GTC&",
        ),
        (
            with(&|r| (r.amount, r.effect) = (qty, PositionEffect::Open)),
            "&workingType=CONTRACT_PRICE&quantity=0.010&clientAlgoId=",
        ),
        (
            with(&|r| r.position_side = Some(PositionSide::Long)),
            "&closePosition=true&positionSide=LONG&clientAlgoId=",
        ),
    ];
    let server = fixed(200, PLACED).await;
    let native = client(&server).native();
    for (request, expected) in cases {
        match native.place_algo(&instrument(), request).await {
            AlgoOutcome::Accepted(order) => {
                assert_eq!((order.id, order.client_id.as_str()), (2146760, "sl-1"));
                assert_eq!(order.instrument, Some(btc()));
                assert_eq!(order.status, AlgoStatus::New);
            }
            other => panic!("{other:?}"),
        }
        let sent = server.requests_to("POST", PATH).pop().unwrap().query;
        assert!(sent.contains(expected), "{sent}");
    }
}

#[tokio::test]
async fn refuses_impossible_requests_before_sending() {
    let changes: [fn(&mut AlgoRequest); 5] = [
        |r| r.effect = PositionEffect::Open,
        |r| r.order = OrderKind::Limit("40000.1".parse().unwrap()),
        |r| r.trigger_price = "40000.05".parse().unwrap(),
        |r| r.trigger_price = "0".parse().unwrap(),
        |r| r.position_side = Some(PositionSide::Short),
    ];
    let server = fixed(200, PLACED).await;
    let native = client(&server).native();
    for (index, change) in changes.into_iter().enumerate() {
        let mut request = stop();
        change(&mut request);
        let outcome = native.place_algo(&instrument(), request).await;
        assert!(
            matches!(outcome, AlgoOutcome::NotSent(_)),
            "{index}: {outcome:?}"
        );
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn lost_responses_can_be_checked() {
    let server = MockServer::start(|request| match request.method.as_str() {
        "GET" if request.path == PATH => Reply::new(200, PLACED),
        "GET" => Reply::new(200, TIME),
        _ => Reply::Drop,
    })
    .await;
    let native = client(&server).native();
    let mut request = stop();
    request.client_algo_id = None;
    let AlgoOutcome::Unknown(reference) = native.place_algo(&instrument(), request).await else {
        panic!("a lost response must be unknown");
    };
    let AlgoId::ClientId(id) = &reference.id else {
        panic!("only the client identifier is known");
    };
    assert_eq!(native.algo_order(&reference).await.unwrap().id, 2146760);
    let asked = server.requests_to("GET", PATH).pop().unwrap();
    assert_eq!(asked.param("clientAlgoId"), Some(id.as_str()));

    let outcome = native.cancel_algo(&by_id(2146760)).await;
    assert!(matches!(
        outcome,
        AlgoOutcome::Unknown(AlgoRef {
            id: AlgoId::Id(2146760),
            ..
        })
    ));
    let sent = server.requests_to("DELETE", PATH);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].param("algoId"), Some("2146760"));
}

#[tokio::test]
async fn cancels_and_reports_refusals() {
    let server = fixed(
        200,
        r#"{"algoId":1,"clientAlgoId":"x","code":"200","msg":"success"}"#,
    )
    .await;
    let outcome = client(&server).native().cancel_algo(&by_id(1)).await;
    assert!(matches!(outcome, AlgoOutcome::Accepted(())));
    let server = fixed(400, r#"{"code":-2011,"msg":"Unknown order sent."}"#).await;
    match client(&server).native().cancel_algo(&by_id(1)).await {
        AlgoOutcome::Rejected(error) => assert_eq!(error.kind, ErrorKind::NotFound),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn lists_open_conditional_orders() {
    let body =
        r#"[{"algoId":7,"clientAlgoId":"a","algoStatus":"SOMETHING_NEW","symbol":"BTCUSDT"}]"#;
    let server = fixed(200, body).await;
    let orders = client(&server)
        .native()
        .open_algos(Some(&btc()))
        .await
        .unwrap();
    assert_eq!(orders[0].status, AlgoStatus::Other("SOMETHING_NEW".into()));
    let sent = &server.requests_to("GET", "/fapi/v1/openAlgoOrders")[0];
    assert_eq!(sent.param("symbol"), Some("BTCUSDT"));
}

#[tokio::test]
async fn reads_the_mark_price() {
    let body = r#"{"symbol":"BTCUSDT","markPrice":"47153.10000000","indexPrice":"47162.52152174",
        "lastFundingRate":"-0.00010000","nextFundingTime":1798012800000,"time":1797990155006}"#;
    let server = fixed(200, body).await;
    let mark = client(&server).native().mark_price(&btc()).await.unwrap();
    assert_eq!(mark.mark, "47153.1".parse().unwrap());
    assert_eq!(mark.index, "47162.52152174".parse().unwrap());
    assert_eq!(mark.funding_rate, "-0.0001".parse().unwrap());
    assert_eq!(mark.next_funding, Timestamp(1798012800000));
}

#[tokio::test]
async fn refuses_references_of_another_environment() {
    let server = fixed(200, PLACED).await;
    let native = client(&server).native();
    let mut reference = by_id(1);
    reference.venue = Environment::Live.venue_id();
    let outcome = native.cancel_algo(&reference).await;
    assert!(matches!(outcome, AlgoOutcome::NotSent(_)), "{outcome:?}");
    assert!(native.algo_order(&reference).await.is_err());
    assert!(server.requests().is_empty());
}
