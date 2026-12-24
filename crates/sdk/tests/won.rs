//! Signed REST and public streams, using only local keys for trading.
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use cex_sdk::*;
use cex_testkit::mock::{MockRequest, MockServer, Reply};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256, Sha512};
use std::sync::Mutex;

fn config(server: &MockServer) -> upbit::Config {
    upbit::Config {
        rest: Some(server.url()),
        ..Default::default()
    }
}
fn keys() -> upbit::Credentials {
    upbit::Credentials::new("mock-api-key", "secret-test-key")
}
fn buy() -> OrderRequest<()> {
    OrderRequest::limit(
        Side::Buy,
        PositionEffect::Open,
        "100000000".parse().unwrap(),
        "0.0001".parse().unwrap(),
    )
}

fn verify(req: &MockRequest, up: bool) -> String {
    let jwt = req
        .header("authorization")
        .unwrap()
        .strip_prefix("Bearer ")
        .unwrap();
    let (unsigned, signature) = jwt.rsplit_once('.').unwrap();
    let (header, claims) = unsigned.split_once('.').unwrap();
    let decode = |data: &str| serde_json::from_slice::<Value>(&B64.decode(data).unwrap()).unwrap();
    let header = decode(header);
    let claims = decode(claims);
    let signature = B64.decode(signature).unwrap();
    assert_eq!(header["typ"], "JWT");
    assert_eq!(claims["access_key"], "mock-api-key");
    if up {
        assert_eq!(header["alg"], "HS512");
        assert!(claims.get("timestamp").is_none());
        let mut mac = Hmac::<Sha512>::new_from_slice(b"secret-test-key").unwrap();
        mac.update(unsigned.as_bytes());
        mac.verify_slice(&signature).unwrap();
    } else {
        assert_eq!(header["alg"], "HS256");
        assert!(claims["timestamp"].as_i64().unwrap() > 0);
        let mut mac = Hmac::<Sha256>::new_from_slice(b"secret-test-key").unwrap();
        mac.update(unsigned.as_bytes());
        mac.verify_slice(&signature).unwrap();
    }
    let query = if req.method == "POST" {
        assert_eq!(req.header("content-type"), Some("application/json"));
        req.body
            .trim_matches(['{', '}'])
            .replace('"', "")
            .replace(':', "=")
            .replace(',', "&")
    } else {
        req.query.clone()
    };
    if query.is_empty() {
        assert!(claims.get("query_hash").is_none());
    } else {
        assert_eq!(claims["query_hash_alg"], "SHA512");
        let digest: String = Sha512::digest(query)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(claims["query_hash"], digest);
    }
    claims["nonce"].as_str().unwrap().to_owned()
}

async fn mock(up: bool, loss: bool) -> MockServer {
    let cid = Mutex::new(String::new());
    let nonces = Mutex::new(std::collections::HashSet::new());
    MockServer::start(move |r|{
        if r.path=="/v1/market/all"{
            assert_eq!(r.header("authorization"),None);
            return Reply::new(200,r#"[{"market":"KRW-BTC"},{"market":"BTC-ETH"}]"#)
        }
        let nonce=verify(r,up);
        assert!(nonces.lock().unwrap().insert(nonce));
        let (name,id,kind)=if up {("identifier","uuid","ord_type")}else{("client_order_id","order_id","order_type")};
        let mut cid=cid.lock().unwrap();
        if r.method=="POST" {
            assert_eq!(r.path,if up{"/v1/orders"}else{"/v2/orders"});
            let v:Value=serde_json::from_str(&r.body).unwrap();
            assert!(cid.is_empty(),"duplicate submission");
            *cid=v[name].as_str().unwrap().to_owned();
            assert_eq!(cid.len(),32);
            assert_eq!(v,json!({"market":"KRW-BTC","side":"bid","price":"100000000","volume":"0.0001",kind:"limit",name:*cid}));
            if loss{return Reply::Drop}
        }
        let mut order=json!({"market":"KRW-BTC","side":"bid","state":"wait","price":"100000000",
            "volume":"0.0001","executed_volume":"0.00005","executed_funds":"5000",name:*cid,
            "created_at":"2026-01-10T01:02:03+09:00",id:"order-1",kind:"limit"});
        match (r.method.as_str(),r.path.as_str()){
            ("POST",_)=>Reply::new(201,order.to_string()),
            ("GET","/v1/accounts")=>Reply::new(200,r#"[{"currency":"KRW","balance":"9000.1","locked":"1000.2"}]"#),
            ("GET","/v1/order")=>{
                assert!(r.param("uuid")==Some("order-1")||r.param(name)==Some(&*cid));
                order["uuid"]=json!("order-1");
                order["ord_type"]=json!("limit");
                order["trades"]=json!([{"market":"KRW-BTC","side":"bid","uuid":"f1","price":"100000000",
                    "volume":"0.00005","created_at":"2026-01-10T01:02:04+09:00"}]);
                Reply::new(200,order.to_string())
            }
            ("GET","/v1/orders/open") if up=>{
                assert_eq!(r.param("page"),Some("1"));
                Reply::new(200,json!([order]).to_string())
            }
            ("GET","/v2/orders/pending") if !up=>{
                if let Some(cursor)=r.param("next_key"){
                    assert_eq!(cursor,"cursor-2");
                    Reply::new(200,r#"{"data":[],"has_next":false}"#)
                }else{Reply::new(200,json!({"data":[order],"has_next":true,"next_key":"cursor-2"}).to_string())}
            }
            ("DELETE",_)=>{
                assert_eq!(r.path,if up{"/v1/order"}else{"/v2/order"});
                assert_eq!(r.param(id),Some("order-1"));
                if loss { Reply::Drop }else{Reply::new(200,json!({id:"order-1"}).to_string())}
            }
            _=>panic!("unrecognized endpoint")
        }
    }).await
}

macro_rules! lifecycle {
    ($name:ident,$venue:ident,$up:expr) => {
        #[tokio::test]
        async fn $name() {
            for loss in [true, false] {
                let server = mock($up, loss).await;
                let client = $venue::Spot::authenticated(config(&server), keys()).unwrap();
                let p = client.instrument("KRW-BTC").await.unwrap();
                let prepared = client.prepare(&p, buy()).unwrap();
                let ticket = prepared.ticket().clone();
                let ack = match client.submit(prepared).await {
                    SubmitOutcome::Accepted(a) if !loss => Some(a),
                    SubmitOutcome::Unknown(t) if loss => {
                        assert_eq!(t, ticket);
                        None
                    }
                    other => panic!("unexpected outcome {other:?}"),
                };
                let Lookup::Found {
                    order,
                    matched: MatchBasis::ExactId,
                } = client.lookup(&ticket).await.unwrap()
                else {
                    panic!("lookup")
                };
                let reference = &order.reference;
                if let Some(ack) = ack {
                    assert_eq!(&ack.order, reference);
                }
                assert_eq!(order.status, OrderStatus::PartiallyFilled);
                assert_eq!(order.average_price.unwrap(), "100000000".parse().unwrap());
                assert_eq!(client.order(reference).await.unwrap(), order);
                let fills = client.order_fills(reference).await.unwrap();
                assert_eq!(fills[0].qty, order.filled);
                assert_eq!(
                    client.open_orders(Some(&p.id)).await.unwrap(),
                    std::slice::from_ref(&order)
                );
                let other = $venue::Spot::authenticated(
                    config(&server),
                    $venue::Credentials::new("second", "secret"),
                )
                .unwrap();
                assert!(matches!(
                    other.submit(client.prepare(&p, buy()).unwrap()).await,
                    SubmitOutcome::NotSent(_)
                ));
                assert!(matches!(
                    other.cancel(reference).await,
                    SubmitOutcome::NotSent(_)
                ));
                match client.cancel(reference).await {
                    SubmitOutcome::Accepted(_) if !loss => (),
                    SubmitOutcome::Unknown(t) if loss => assert!(matches!(
                        client.lookup(&t).await.unwrap(),
                        Lookup::Found { .. }
                    )),
                    other => panic!("unexpected cancel {other:?}"),
                }
                assert_eq!(
                    client.balances().await.unwrap()[0].total,
                    "10000.3".parse().unwrap()
                );
                assert_eq!(
                    client.buying_power(&p.id).await.unwrap(),
                    "9000.1".parse().unwrap()
                );
                for method in ["POST", "DELETE"] {
                    assert_eq!(
                        server
                            .requests()
                            .iter()
                            .filter(|r| r.method == method)
                            .count(),
                        1
                    );
                }
            }
        }
    };
}
lifecycle!(upbit_order_recovery, upbit, true);
lifecycle!(bithumb_order_recovery, bithumb, false);

#[tokio::test]
async fn account_and_trading_rules_fail_before_sending() {
    let server = mock(true, false).await;
    let public = upbit::Spot::new(config(&server)).unwrap();
    assert_eq!(
        public.balances().await.unwrap_err().kind,
        ErrorKind::Authentication
    );
    let client = upbit::Spot::authenticated(config(&server), keys()).unwrap();
    let up = client.instrument("KRW-BTC").await.unwrap();
    let other = client.instrument("BTC-ETH").await.unwrap();
    let bh = bithumb::Spot::new(config(&server))
        .unwrap()
        .instrument("KRW-BTC")
        .await
        .unwrap();
    assert_eq!(other.round_qty("1".parse().unwrap(), Rounding::Floor), None);
    let tick = |p: &SpotInstrument, price: &str| {
        p.ticks
            .as_ref()
            .unwrap()
            .tick_at(price.parse().unwrap())
            .to_string()
    };
    assert_eq!(tick(&bh, "1"), "0.001");
    assert_eq!(tick(&up, "1"), "0.01");
    assert_eq!(tick(&up, "5000"), "5");
    assert!(client.prepare(&bh, buy()).is_err());
    assert!(client.prepare(&other, buy()).is_err());
    for request in [
        OrderRequest {
            qty: "0.00001".parse().unwrap(),
            ..buy()
        },
        OrderRequest {
            qty: "0.000100001".parse().unwrap(),
            ..buy()
        },
        OrderRequest {
            kind: OrderKind::Limit("100000001".parse().unwrap()),
            ..buy()
        },
        OrderRequest {
            kind: OrderKind::Market,
            ..buy()
        },
        OrderRequest {
            effect: PositionEffect::Reduce,
            ..buy()
        },
        OrderRequest {
            tif: TimeInForce::Ioc,
            ..buy()
        },
    ] {
        assert!(matches!(
            client.place(&up, request).await,
            SubmitOutcome::NotSent(_)
        ));
    }
    assert_eq!(server.requests().len(), 3);
    let debug = format!("{:?}", keys());
    assert!(!debug.contains("mock-api-key") && !debug.contains("secret-test-key"));
}

#[tokio::test]
async fn never_guess_execution_from_an_error_or_inconsistent_receipt() {
    for (status, body, rejected) in [
        (
            400,
            r#"{"error":{"name":"insufficient_funds_bid","message":"secret-test-key"}}"#,
            true,
        ),
        (503, r#"{"error":{"name":"insufficient_funds_bid"}}"#, false),
        (400, r#"{"error":{"name":"duplicate_identifier"}}"#, false),
        (201, r#"{"uuid":"1","market":"KRW-ETH"}"#, false),
        (200, "{", false),
    ] {
        let server = MockServer::start(move |r| match r.method.as_str() {
            "POST" => Reply::new(status, body),
            _ if r.path == "/v1/order" => {
                Reply::new(404, r#"{"error":{"name":"order_not_found"}}"#)
            }
            _ => Reply::new(200, r#"[{"market":"KRW-BTC"}]"#),
        })
        .await;
        let client = upbit::Spot::authenticated(config(&server), keys()).unwrap();
        let p = client.instrument("KRW-BTC").await.unwrap();
        let outcome = client.place(&p, buy()).await;
        assert!(!format!("{outcome:?}").contains("secret-test-key"));
        match outcome {
            SubmitOutcome::Rejected(e) if rejected => {
                assert_eq!(e.0.kind, ErrorKind::InsufficientBalance)
            }
            SubmitOutcome::Unknown(t) if !rejected => {
                assert!(matches!(client.lookup(&t).await.unwrap(), Lookup::NotFound))
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(server.requests_to("POST", "/v1/orders").len(), 1);
    }
}

fn stream_config(server: &MockServer) -> upbit::Config {
    upbit::Config {
        ws: Some(server.url().replace("http:", "ws:")),
        ..config(server)
    }
}

fn book_event(code: &str) -> String {
    json!({"type":"orderbook","code":code,"timestamp":123,
        "orderbook_units":[{"ask_price":"24","ask_size":"1","bid_price":"20","bid_size":"0"},
            {"ask_price":"22","ask_size":"0.32","bid_price":"21","bid_size":"6.0"}]
    })
    .to_string()
}
const EXECUTION: &str = r#"{"type":"trade","code":"KRW-BTC","trade_timestamp":1700000000000,"trade_price":21,"trade_volume":0.00000001,"sequential_id":12345678912345678912,"ask_bid":"BID"}"#;
async fn event(stream: &mut EventStream<MarketEvent>) -> MarketEvent {
    use futures_util::StreamExt;
    tokio::time::timeout(std::time::Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn stream_waits_for_all_channels_and_restores_the_subscription_after_a_gap() {
    let server = MockServer::start(|_| Reply::Drop).await;
    let client = upbit::Spot::authenticated(stream_config(&server), keys()).unwrap();
    let id = InstrumentId::new(client.id(), "KRW-BTC");
    let opened = tokio::spawn(async move {
        client
            .market_events(&[id], &[MarketChannel::Book, MarketChannel::Trades])
            .await
    });
    let mut socket = server.accept().await;
    assert!(socket.request.header("authorization").is_none());
    let sub: Value = serde_json::from_str(&socket.receive().await.unwrap()).unwrap();
    assert_eq!(sub[1], json!({"type":"orderbook","codes":["KRW-BTC"]}));
    assert_eq!(sub[2], json!({"type":"trade","codes":["KRW-BTC"]}));
    socket.send(book_event("KRW-BTC")).await;
    tokio::task::yield_now().await;
    assert!(!opened.is_finished());
    socket.send(EXECUTION).await;
    let mut stream = opened.await.unwrap().unwrap();
    let MarketEvent::Book(book) = event(&mut stream).await else {
        panic!("book")
    };
    assert_eq!(book.bids.len(), 1);
    assert_eq!(book.asks[0].price, "22".parse().unwrap());
    let MarketEvent::Trade(t) = event(&mut stream).await else {
        panic!("trade")
    };
    assert_eq!(t.id.as_deref(), Some("12345678912345678912"));
    assert_eq!(t.qty, "0.00000001".parse().unwrap());
    assert_eq!(t.taker, Some(Side::Buy));
    socket.send(book_event("KRW-ETH")).await;
    assert!(matches!(
        event(&mut stream).await,
        MarketEvent::Gap {
            reason: GapReason::Undecodable,
            ..
        }
    ));
    assert!(matches!(
        event(&mut stream).await,
        MarketEvent::Gap {
            reason: GapReason::Disconnected,
            ..
        }
    ));
    let mut next = server.accept().await;
    let again: Value = serde_json::from_str(&next.receive().await.unwrap()).unwrap();
    assert_ne!(again[0]["ticket"], sub[0]["ticket"]);
    assert_eq!(
        &again.as_array().unwrap()[1..],
        &sub.as_array().unwrap()[1..]
    );
    next.send(EXECUTION).await;
    next.send(book_event("KRW-BTC")).await;
    assert!(matches!(
        event(&mut stream).await,
        MarketEvent::Gap {
            reason: GapReason::Reconnected,
            ..
        }
    ));
    assert!(matches!(event(&mut stream).await, MarketEvent::Trade(_)));
    assert!(matches!(event(&mut stream).await, MarketEvent::Book(_)));
}

#[tokio::test]
async fn bad_subscriptions_fail_locally_and_venue_refusals_are_terminal() {
    let server = MockServer::start(|_| Reply::Drop).await;
    let client = bithumb::Spot::new(stream_config(&server)).unwrap();
    let id = InstrumentId::new(client.id(), "KRW-BTC");
    let book = MarketChannel::Book;
    for (ids, channels) in [
        (vec![], vec![book]),
        (vec![id.clone()], vec![]),
        (vec![id.clone(), id.clone()], vec![book]),
        (vec![id.clone()], vec![book, book]),
        (
            vec![InstrumentId::new(VenueId::new("upbit-spot"), "KRW-BTC")],
            vec![book],
        ),
    ] {
        assert!(
            matches!(client.market_events(&ids,&channels).await,Err(e) if e.kind==ErrorKind::Validation)
        );
    }
    assert!(server.requests().is_empty());
    let opened = tokio::spawn(async move { client.market_events(&[id], &[book]).await });
    let mut socket = server.accept().await;
    socket.receive().await.unwrap();
    socket.send(r#"{"error":{"name":"INVALID_PARAM"}}"#).await;
    assert!(matches!(opened.await.unwrap(),Err(e) if e.kind==ErrorKind::Validation));
    assert_eq!(server.requests().len(), 1);
}
