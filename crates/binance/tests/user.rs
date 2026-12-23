//! Order event stream against a mock venue.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cex_binance::{Config, Environment, Usdm};
use cex_core::{
    ErrorKind, EventStream, GapReason, MarketData, OrderEvent, OrderEvents, OrderKind, OrderStatus,
    PositionEffect, Side, TimeInForce, Timestamp,
};
use cex_testkit::mock::{MockServer, Reply};
use common::{btc, client, client_within, fixed};
use futures_util::StreamExt;
use tokio::time::timeout;

/// Hands out the keys `key1`, `key2` and so on.
async fn venue() -> MockServer {
    let keys = AtomicUsize::new(0);
    MockServer::start(move |request| {
        assert_eq!(
            (request.method.as_str(), request.path.as_str()),
            ("POST", "/fapi/v1/listenKey")
        );
        assert_eq!(request.header("x-mbx-apikey"), Some("test-key"));
        assert_eq!(request.query, "");
        let number = keys.fetch_add(1, Ordering::Relaxed) + 1;
        Reply::new(200, format!(r#"{{"listenKey":"key{number}"}}"#))
    })
    .await
}

/// Order update with the given execution type, status and fill.
fn update(execution: &str, status: &str, last: &str, filled: &str, trade: i64) -> String {
    format!(
        r#"{{"e":"ORDER_TRADE_UPDATE","E":9,"T":8,"o":{{"s":"BTCUSDT","c":"mine","S":"SELL",
        "o":"LIMIT","f":"GTC","q":"0.010","p":"50000.1","ap":"50000.2","sp":"0","x":"{execution}",
        "X":"{status}","i":77,"l":"{last}","z":"{filled}","L":"50000.3","T":8,"t":{trade},
        "m":true,"R":true,"wt":"CONTRACT_PRICE","ot":"LIMIT","ps":"BOTH","cp":false,"rp":"0"}}}}"#
    )
}

async fn next(events: &mut EventStream<OrderEvent>) -> OrderEvent {
    timeout(Duration::from_secs(5), events.next())
        .await
        .expect("an event must arrive")
        .expect("the stream must stay open")
        .unwrap()
}

#[tokio::test]
async fn reports_orders_and_fills() {
    let server = venue().await;
    let mut events = client(&server).order_events().await.unwrap();
    let mut socket = server.accept().await;
    assert_eq!(socket.request.path, "/private/ws");
    assert_eq!(
        socket.request.query,
        "listenKey=key1&events=ORDER_TRADE_UPDATE"
    );

    socket.send(update("NEW", "NEW", "0", "0", 0)).await;
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.reference.instrument, btc());
    assert_eq!(order.reference.order_id.as_str(), "77");
    assert_eq!(order.client_order_id.unwrap().as_str(), "mine");
    assert_eq!(order.status, OrderStatus::Accepted);
    assert_eq!(
        order.kind,
        Some(OrderKind::Limit("50000.1".parse().unwrap()))
    );
    assert_eq!(order.tif, Some(TimeInForce::Gtc));
    assert_eq!(order.effect, Some(PositionEffect::Reduce));
    assert_eq!(order.created_at, Some(Timestamp(8)));

    socket
        .send(r#"{"e":"ACCOUNT_UPDATE","E":9,"T":8,"a":{}}"#)
        .await;
    socket
        .send(update("TRADE", "PARTIALLY_FILLED", "0.004", "0.006", 5))
        .await;
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(order.filled, "0.006".parse().unwrap());
    assert_eq!(order.created_at, None);
    let OrderEvent::Fill(fill) = next(&mut events).await else {
        panic!("expected a fill");
    };
    assert_eq!(fill.id.as_deref(), Some("5"));
    assert_eq!((fill.side, fill.time), (Side::Sell, Timestamp(8)));
    assert_eq!(fill.price, "50000.3".parse().unwrap());
    assert_eq!(fill.qty, "0.004".parse().unwrap());
    assert_eq!(fill.cumulative, Some("0.006".parse().unwrap()));

    // Later executions of the order are no fills.
    socket
        .send(update("CANCELED", "CANCELED", "0", "0.006", 0))
        .await;
    let OrderEvent::Update(order) = next(&mut events).await else {
        panic!("expected an update");
    };
    assert_eq!(order.status, OrderStatus::Canceled);

    socket.send(r#"{"e":"ORDER_TRADE_UPDATE","o":{}}"#).await;
    assert_eq!(
        next(&mut events).await,
        OrderEvent::Gap(GapReason::Undecodable)
    );
}

#[tokio::test]
async fn an_expired_key_is_replaced() {
    let server = venue().await;
    let mut events = client(&server).order_events().await.unwrap();
    let mut socket = server.accept().await;
    socket
        .send(r#"{"e":"listenKeyExpired","E":9,"listenKey":"key1"}"#)
        .await;
    assert_eq!(
        next(&mut events).await,
        OrderEvent::Gap(GapReason::Disconnected)
    );
    let socket = server.accept().await;
    assert_eq!(socket.request.param("listenKey"), Some("key2"));
    assert_eq!(
        next(&mut events).await,
        OrderEvent::Gap(GapReason::Reconnected)
    );
}

#[tokio::test]
async fn a_refused_key_is_an_error() {
    let server = fixed(
        401,
        r#"{"code":-2015,"msg":"Invalid API-key, IP, or permissions."}"#,
    )
    .await;
    let error = client(&server).order_events().await.err().unwrap();
    assert_eq!(error.kind, ErrorKind::Authentication);
}

#[tokio::test]
async fn needs_credentials() {
    let client = Usdm::new(Config::new(Environment::Testnet)).unwrap();
    let error = client.order_events().await.err().unwrap();
    assert_eq!(error.kind, ErrorKind::Authentication);
}

/// Whoever orders next must not miss the fill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returns_only_once_events_can_arrive() {
    let server = MockServer::start(|_| {
        std::thread::sleep(Duration::from_millis(200));
        Reply::new(200, r#"{"listenKey":"key1"}"#)
    })
    .await;
    let _events = client(&server).order_events().await.unwrap();
    let paths: Vec<_> = server.requests().into_iter().map(|r| r.path).collect();
    assert_eq!(paths, ["/fapi/v1/listenKey", "/private/ws"]);
}

#[tokio::test]
async fn gives_up_when_no_connection_succeeds() {
    let server = fixed(503, "down").await;
    let client = client_within(&server.url(), Duration::from_millis(300));
    let error = client.order_events().await.err().unwrap();
    assert_eq!(error.kind, ErrorKind::Timeout);
}

/// Heavy use of queries must not cost the order events.
#[tokio::test]
async fn connects_when_queries_have_used_up_their_share() {
    let server = MockServer::start(|request| match request.path.as_str() {
        "/fapi/v1/listenKey" => Reply::new(200, r#"{"listenKey":"key1"}"#),
        _ => Reply::new(200, r#"{"price":"1"}"#).header("x-mbx-used-weight-1m", "2200"),
    })
    .await;
    let client = client_within(&server.url(), Duration::from_secs(1));
    client.ticker(&btc()).await.unwrap();
    let refused = client.ticker(&btc()).await.unwrap_err();
    assert_eq!(refused.kind, ErrorKind::RateLimited);
    let _events = client.order_events().await.unwrap();
}
