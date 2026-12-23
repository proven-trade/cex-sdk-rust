//! Orders, account and settings against a mock venue.

mod common;
#[path = "common/exchange.rs"]
mod exchange;

use cex_binance::{Config, Environment, PositionSide, Usdm, UsdmOptions};
use cex_core::{
    AccountRead, Amendment, ClientOrderId, ErrorKind, Lookup, MarginMode, MatchBasis, OrderAmend,
    OrderEntry, OrderKind, OrderQuery, OrderRequest, OrderStatus, PerpSettings, PositionEffect,
    PositionRead, Side, SubmitOutcome, TimeInForce, Timestamp,
};
use cex_testkit::conformance;
use cex_testkit::mock::{MockServer, Reply};
use common::{TIME, btc, client, client_at, fixed, instrument};
use exchange::{Exchange, Fault};

type Request = OrderRequest<UsdmOptions>;
type Change = fn(&mut Request);

fn buy() -> Request {
    let (price, qty) = ("50000.1".parse().unwrap(), "0.010".parse().unwrap());
    OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty)
}

fn accepted<T: std::fmt::Debug>(outcome: SubmitOutcome<T>) -> T {
    match outcome {
        SubmitOutcome::Accepted(value) => value,
        other => panic!("expected acceptance, got {other:?}"),
    }
}

#[tokio::test]
async fn passes_the_shared_conformance_suite() {
    let exchange = Exchange::start().await;
    let client = client(&exchange.server);
    let (low, lower) = ("50000.1".parse().unwrap(), "49000.1".parse().unwrap());
    let qty = "0.010".parse().unwrap();
    conformance::order_lifecycle(&client, &instrument(), low, qty).await;
    conformance::amend_lifecycle(&client, &instrument(), low, lower, qty).await;
}

#[tokio::test]
async fn sends_a_signed_limit_order() {
    let exchange = Exchange::start().await;
    let mut request = buy();
    request.options.client_order_id = Some(ClientOrderId::new("my-order:1"));
    let ack = accepted(client(&exchange.server).place(&instrument(), request).await);
    assert_eq!(ack.order.order_id.as_str(), "1");
    assert_eq!(ack.effective_tif, Some(TimeInForce::Gtc));
    let sent = &exchange.server.requests_to("POST", "/fapi/v1/order")[0];
    let (order, rest) = sent
        .query
        .split_once("&recvWindow=5000&timestamp=")
        .unwrap();
    assert_eq!(
        order,
        "symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=0.010&price=50000.1&timeInForce=GTC\
         &newClientOrderId=my-order%3A1&newOrderRespType=ACK"
    );
    // The mock venue's clock shows November 2023.
    let (timestamp, signature) = rest.split_once("&signature=").unwrap();
    assert!((0..5_000).contains(&(timestamp.parse::<i64>().unwrap() - 1700000000000)));
    assert_eq!(signature.len(), 64);
    assert_eq!(sent.header("x-mbx-apikey"), Some("test-key"));
}

#[tokio::test]
async fn translates_order_options() {
    let qty = "0.010".parse().unwrap();
    let with = |change: fn(&mut Request)| {
        let mut request = buy();
        change(&mut request);
        request
    };
    let cases = [
        (
            OrderRequest::market(Side::Sell, PositionEffect::Reduce, qty),
            "side=SELL&type=MARKET&quantity=0.010&reduceOnly=true&",
        ),
        (with(|r| r.tif = TimeInForce::Ioc), "timeInForce=IOC&"),
        (with(|r| r.tif = TimeInForce::Fok), "timeInForce=FOK&"),
        (with(|r| r.options.post_only = true), "timeInForce=GTX&"),
        (
            with(|r| r.options.position_side = Some(PositionSide::Long)),
            "&positionSide=LONG&",
        ),
    ];
    let exchange = Exchange::start().await;
    let client = client(&exchange.server);
    for (request, expected) in cases {
        accepted(client.place(&instrument(), request).await);
        let sent = exchange.server.requests().pop().unwrap().query;
        assert!(sent.contains(expected), "{sent}");
    }
}

#[tokio::test]
async fn refuses_impossible_orders_before_sending() {
    let exchange = Exchange::start().await;
    let client = client(&exchange.server);
    let mut market = Request::market(Side::Buy, PositionEffect::Open, "1".parse().unwrap());
    market.tif = TimeInForce::Ioc;
    let mut cases = vec![(market, ErrorKind::Unsupported)];
    let changes: [(Change, ErrorKind); 6] = [
        (|r| r.tif = TimeInForce::Day, ErrorKind::Unsupported),
        (
            |r| r.kind = OrderKind::Limit("50000.15".parse().unwrap()),
            ErrorKind::Validation,
        ),
        (
            |r| r.options.client_order_id = Some(ClientOrderId::new("sp ace")),
            ErrorKind::Validation,
        ),
        (
            |r| r.options.client_order_id = Some(ClientOrderId::new("x".repeat(37))),
            ErrorKind::Validation,
        ),
        // Buying can only open a long or reduce a short.
        (
            |r| r.options.position_side = Some(PositionSide::Short),
            ErrorKind::Validation,
        ),
        (
            |r| (r.options.post_only, r.tif) = (true, TimeInForce::Fok),
            ErrorKind::Unsupported,
        ),
    ];
    for (change, kind) in changes {
        let mut request = buy();
        change(&mut request);
        cases.push((request, kind));
    }
    for (request, kind) in cases {
        match client.place(&instrument(), request.clone()).await {
            SubmitOutcome::NotSent(error) => assert_eq!(error.kind, kind, "{request:?}"),
            other => panic!("{request:?} was not refused: {other:?}"),
        }
    }
    let mut foreign = instrument();
    foreign.id.venue = Environment::Live.venue_id();
    assert!(client.prepare(&foreign, buy()).is_err());
    assert!(exchange.server.requests().is_empty());
}

#[tokio::test]
async fn ambiguous_responses_are_unknown_and_recoverable() {
    let faults = [
        Fault::LoseResponse,
        Fault::RespondAfter(
            503,
            r#"{"code":0,"msg":"Unknown error, please check your request or try again later."}"#,
        ),
        Fault::RespondAfter(
            400,
            r#"{"code":-1007,"msg":"Timeout waiting for response from backend server."}"#,
        ),
        Fault::RespondAfter(200, "<html>surprise</html>"),
        Fault::RespondAfter(200, "{}"),
        Fault::RespondAfter(403, "<html>blocked</html>"),
        Fault::RespondAfter(502, "<html>bad gateway</html>"),
    ];
    for fault in faults {
        let exchange = Exchange::start().await;
        let client = client(&exchange.server);
        exchange.inject(fault);
        let SubmitOutcome::Unknown(ticket) = client.place(&instrument(), buy()).await else {
            panic!("{fault:?} must leave the outcome unknown");
        };
        assert_eq!(
            exchange.server.requests_to("POST", "/fapi/v1/order").len(),
            1
        );
        match client.lookup(&ticket).await.unwrap() {
            Lookup::Found { order, matched } => {
                assert_eq!(matched, MatchBasis::ExactId);
                assert_eq!(order.client_order_id, ticket.client_order_id);
            }
            other => panic!("{fault:?}: {other:?}"),
        }
        assert_eq!(exchange.order_count(), 1);
    }
}

#[tokio::test]
async fn definite_refusals_are_rejections() {
    let cases = [
        (
            503,
            r#"{"code":0,"msg":"Service Unavailable."}"#,
            ErrorKind::Unavailable,
        ),
        (
            503,
            r#"{"code":-1008,"msg":"Server is currently overloaded with other requests."}"#,
            ErrorKind::Unavailable,
        ),
        (
            400,
            r#"{"code":-2019,"msg":"Margin is insufficient."}"#,
            ErrorKind::InsufficientBalance,
        ),
        (
            400,
            r#"{"code":-4116,"msg":"ClientOrderId is duplicated."}"#,
            ErrorKind::Validation,
        ),
        (
            401,
            r#"{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}"#,
            ErrorKind::Authentication,
        ),
        (
            429,
            r#"{"code":-1015,"msg":"Too many new orders."}"#,
            ErrorKind::RateLimited,
        ),
    ];
    for (status, body, kind) in cases {
        let exchange = Exchange::start().await;
        let client = client(&exchange.server);
        exchange.inject(Fault::RespondInstead(status, body));
        let ticket = {
            let prepared = client.prepare(&instrument(), buy()).unwrap();
            let ticket = prepared.ticket().clone();
            match client.submit(prepared).await {
                SubmitOutcome::Rejected(rejection) => assert_eq!(rejection.0.kind, kind),
                other => panic!("{body}: {other:?}"),
            }
            ticket
        };
        assert_eq!(client.lookup(&ticket).await.unwrap(), Lookup::NotFound);
    }
}

#[tokio::test]
async fn lost_amendments_and_cancels_can_be_checked() {
    let exchange = Exchange::start().await;
    let client = client(&exchange.server);
    let ack = accepted(client.place(&instrument(), buy()).await);
    let order = client.order(&ack.order).await.unwrap();
    let change = Amendment {
        price: "49000.0".parse().unwrap(),
        qty: order.qty,
    };
    exchange.inject(Fault::LoseResponse);
    let SubmitOutcome::Unknown(ticket) = client.amend(&instrument(), &order, change).await else {
        panic!("a lost amendment must be unknown");
    };
    let Lookup::Found { order, .. } = client.lookup(&ticket).await.unwrap() else {
        panic!("the order must be found");
    };
    assert_eq!(order.kind, Some(OrderKind::Limit(change.price)));
    exchange.inject(Fault::LoseResponse);
    let SubmitOutcome::Unknown(ticket) = client.cancel(&ack.order).await else {
        panic!("a lost cancel must be unknown");
    };
    let Lookup::Found { order, .. } = client.lookup(&ticket).await.unwrap() else {
        panic!("the order must be found");
    };
    assert_eq!(order.status, OrderStatus::Canceled);
    match client.cancel(&ack.order).await {
        SubmitOutcome::Rejected(rejection) => assert_eq!(rejection.0.kind, ErrorKind::NotFound),
        other => panic!("{other:?}"),
    }
}

/// Binance would cancel the order instead.
#[tokio::test]
async fn refuses_to_shrink_an_order_below_its_fills() {
    let exchange = Exchange::start().await;
    let client = client(&exchange.server);
    let ack = accepted(client.place(&instrument(), buy()).await);
    exchange.fill(1, "0.005");
    let order = client.order(&ack.order).await.unwrap();
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    let change = Amendment {
        price: "49000.0".parse().unwrap(),
        qty: "0.005".parse().unwrap(),
    };
    let outcome = client.amend(&instrument(), &order, change).await;
    assert!(matches!(outcome, SubmitOutcome::NotSent(_)), "{outcome:?}");
    assert!(
        exchange
            .server
            .requests_to("PUT", "/fapi/v1/order")
            .is_empty()
    );
}

#[tokio::test]
async fn describes_orders_placed_elsewhere() {
    let body = r#"{"orderId":9,"symbol":"BTCUSDT","status":"SOMETHING_NEW","clientOrderId":"web_1",
        "price":"0","avgPrice":"51000.5","origQty":"0.000","executedQty":"0.002","timeInForce":"GTD",
        "type":"STOP_MARKET","reduceOnly":false,"closePosition":true,"side":"SELL",
        "positionSide":"BOTH","updateTime":1}"#;
    let server = fixed(200, body).await;
    let reference = cex_core::OrderRef {
        instrument: btc(),
        order_id: cex_core::OrderId::new("9"),
        routing: None,
    };
    let order = client(&server).order(&reference).await.unwrap();
    assert_eq!(order.status, OrderStatus::Unknown);
    assert_eq!(
        (order.kind, order.venue_kind.as_deref()),
        (None, Some("STOP_MARKET"))
    );
    assert_eq!(order.effect, Some(PositionEffect::Reduce));
    assert_eq!(order.average_price, Some("51000.5".parse().unwrap()));
    assert_eq!((order.tif, order.created_at), (None, None));
}

#[tokio::test]
async fn keyless_clients_cannot_trade() {
    let exchange = Exchange::start().await;
    let mut config = Config::new(Environment::Testnet);
    config.endpoints.rest = exchange.server.url();
    let client = Usdm::new(config).unwrap();
    match client.place(&instrument(), buy()).await {
        SubmitOutcome::NotSent(error) => assert_eq!(error.kind, ErrorKind::Authentication),
        other => panic!("{other:?}"),
    }
    assert_eq!(exchange.order_count(), 0);
}

#[tokio::test]
async fn resynchronizes_after_a_timestamp_error() {
    let exchange = Exchange::start().await;
    let client = client(&exchange.server);
    let late = r#"{"code":-1021,"msg":"Timestamp for this request is outside of the recvWindow."}"#;
    exchange.inject(Fault::RespondInstead(400, late));
    let outcome = client.place(&instrument(), buy()).await;
    assert!(matches!(outcome, SubmitOutcome::Rejected(_)), "{outcome:?}");
    accepted(client.place(&instrument(), buy()).await);
    assert_eq!(exchange.server.requests_to("GET", "/fapi/v1/time").len(), 2);
}

#[tokio::test]
async fn reads_balances_and_buying_power() {
    let server = MockServer::start(|request| {
        Reply::new(
            200,
            match request.path.as_str() {
                "/fapi/v1/time" => TIME,
                "/fapi/v3/balance" => {
                    r#"[
                {"asset":"USDT","balance":"100.5","availableBalance":"80.25"},
                {"asset":"BNB","balance":"0.00","availableBalance":"0.00"}]"#
                }
                "/fapi/v1/symbolConfig" => {
                    r#"[{"symbol":"BTCUSDT","marginType":"CROSSED","leverage":20}]"#
                }
                "/fapi/v1/exchangeInfo" => {
                    r#"{"rateLimits":[],"symbols":[{"symbol":"BTCUSDT",
                "contractType":"PERPETUAL","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT",
                "marginAsset":"USDT","filters":[]}]}"#
                }
                other => panic!("unexpected {other}"),
            },
        )
    })
    .await;
    let client = client(&server);
    let balances = client.balances().await.unwrap();
    assert_eq!(balances.len(), 1);
    assert_eq!(balances[0].available, "80.25".parse().unwrap());
    let power = client.buying_power(&btc()).await.unwrap();
    assert_eq!(power, "1605.00".parse().unwrap());
}

#[tokio::test]
async fn reads_open_positions() {
    let body = r#"[
        {"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"-0.005","entryPrice":"50000.5","unRealizedProfit":"-1.25"},
        {"symbol":"ETHUSDT","positionSide":"BOTH","positionAmt":"0.000","entryPrice":"0.0","unRealizedProfit":"0"}]"#;
    let server = fixed(200, body).await;
    let positions = client(&server).positions().await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].net, "-0.005".parse().unwrap());
    assert_eq!(positions[0].unrealized, Some("-1.25".parse().unwrap()));
}

/// The mock venue's clock starts here.
const NOW: i64 = 1_700_000_000_000;
const DAY: i64 = 24 * 60 * 60 * 1000;

/// Serves one fill per entry of `times`, at most 1000 per request, and only
/// within seven days, like Binance.
async fn fill_history(times: Vec<i64>) -> MockServer {
    MockServer::start(move |request| {
        if request.path == "/fapi/v1/time" {
            return Reply::new(200, TIME);
        }
        let number = |name: &str| request.param(name).unwrap().parse::<i64>().unwrap();
        let (start, end) = (number("startTime"), number("endTime"));
        assert!(end - start < 7 * DAY);
        let page: Vec<_> = times
            .iter()
            .enumerate()
            .filter(|(_, time)| (start..=end).contains(*time))
            .take(1000)
            .map(|(id, time)| {
                format!(
                    r#"{{"id":{id},"orderId":7,"price":"1.5","qty":"2","side":"BUY","time":{time}}}"#
                )
            })
            .collect();
        Reply::new(200, format!("[{}]", page.join(",")))
    })
    .await
}

#[tokio::test]
async fn collects_all_fills_once() {
    // Pages break inside a group of equal times, and weeks are empty.
    let mut times: Vec<i64> = (0..2500).map(|index| NOW - 30 * DAY + index / 7).collect();
    times.push(NOW - DAY);
    let server = fill_history(times.clone()).await;
    let since = Timestamp(NOW - 40 * DAY);
    let fills = client(&server).fills(&btc(), since).await.unwrap();
    let ids: Vec<usize> = fills
        .iter()
        .map(|fill| fill.id.as_ref().unwrap().parse().unwrap())
        .collect();
    assert_eq!(ids, (0..times.len()).collect::<Vec<_>>());
    assert_eq!(fills[0].order.order_id.as_str(), "7");
}

#[tokio::test]
async fn admits_when_fills_cannot_be_listed_completely() {
    let server = fill_history(vec![NOW - DAY; 1001]).await;
    let since = Timestamp(NOW - 2 * DAY);
    let error = client(&server).fills(&btc(), since).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Venue);
}

#[tokio::test]
async fn changes_leverage_and_margin_mode() {
    let server = fixed(200, r#"{"symbol":"BTCUSDT","leverage":5}"#).await;
    client(&server).set_leverage(&btc(), 5).await.unwrap();
    let sent = &server.requests_to("POST", "/fapi/v1/leverage")[0];
    assert!(sent.query.starts_with("symbol=BTCUSDT&leverage=5&"));
    // Already being in the requested mode is a success.
    let server = fixed(
        400,
        r#"{"code":-4046,"msg":"No need to change margin type."}"#,
    )
    .await;
    client(&server)
        .set_margin_mode(&btc(), MarginMode::Isolated)
        .await
        .unwrap();
    let server = fixed(
        400,
        r#"{"code":-4048,"msg":"Margin type cannot be changed."}"#,
    )
    .await;
    let result = client(&server)
        .set_margin_mode(&btc(), MarginMode::Cross)
        .await;
    assert_eq!(result.unwrap_err().venue_code.as_deref(), Some("-4048"));
}

#[tokio::test]
async fn hides_secrets() {
    let client = client_at("http://127.0.0.1:1");
    let error = client.balances().await.unwrap_err();
    let shown = format!("{client:?} {error:?} {error}");
    assert!(
        !shown.contains("test-secret") && !shown.contains("test-key"),
        "{shown}"
    );
    assert!(!shown.contains("signature"), "{shown}");
}

/// Otherwise small positions could not be closed with limit orders.
#[tokio::test]
async fn small_orders_may_only_reduce() {
    let exchange = Exchange::start().await;
    let client = client(&exchange.server);
    let (price, qty) = ("40000".parse().unwrap(), "0.001".parse().unwrap());
    let request = |effect| Request::limit(Side::Sell, effect, price, qty);
    let opening = client.prepare(&instrument(), request(PositionEffect::Open));
    assert_eq!(opening.unwrap_err().kind, ErrorKind::Validation);
    let ack = accepted(
        client
            .place(&instrument(), request(PositionEffect::Reduce))
            .await,
    );
    let order = client.order(&ack.order).await.unwrap();
    let change = Amendment {
        price: "39000".parse().unwrap(),
        qty,
    };
    accepted(client.amend(&instrument(), &order, change).await);
}
