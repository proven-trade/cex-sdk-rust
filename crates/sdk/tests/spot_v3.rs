//! Signed API v3 requests exercise only a local matching engine and fake keys.
use cex_sdk::*;
use cex_testkit::{
    conformance::order_lifecycle,
    mock::{MockRequest, MockServer, Reply},
};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use std::sync::Mutex;

const NOW: i64 = 1_700_000_000_000;
const MARKET: &str = "BTCUSDT";
const KEY: &str = "v3-mock-access";
const SECRET: &str = "v3-mock-secret";

fn config(server: &MockServer) -> mexc::Config {
    mexc::Config {
        rest: Some(server.url()),
        ..Default::default()
    }
}
fn binance(server: &MockServer) -> binance_spot::Spot {
    binance_spot::Spot::authenticated(config(server), binance_spot::Credentials::new(KEY, SECRET))
        .unwrap()
}
fn mexc_client(server: &MockServer) -> mexc::Spot {
    mexc::Spot::authenticated(config(server), mexc::Credentials::new(KEY, SECRET)).unwrap()
}
fn ok(v: Value) -> Reply {
    Reply::new(200, v.to_string())
}
fn listing(mx: bool) -> Value {
    json!({"symbols":[{"symbol":MARKET,"status":if mx{"1"}else{"TRADING"},"baseAsset":"BTC","quoteAsset":"USDT",
        "orderTypes":["LIMIT","MARKET"],"isSpotTradingAllowed":true,"quoteAmountPrecision":"5",
        "baseSizePrecision":"0.0001","baseAssetPrecision":5,"quotePrecision":2,
        "tradeSideType":1,"maxQuoteAmount":"200000","filters":[
        {"filterType":"LOT_SIZE","minQty":"0.0001","stepSize":"0.00001","maxQty":"20"},
        {"filterType":"PRICE_FILTER","minPrice":"0.1","maxPrice":"100000","tickSize":"0.01"},
        {"filterType":"NOTIONAL","minNotional":"5","maxNotional":"200000"}]}]})
}

fn verify(r: &MockRequest, mx: bool) {
    let (key, other) = if mx {
        ("x-mexc-apikey", "x-mbx-apikey")
    } else {
        ("x-mbx-apikey", "x-mexc-apikey")
    };
    assert_eq!(r.header(key), Some(KEY));
    assert!(r.header(other).is_none());
    assert_eq!(r.param("recvWindow"), Some("5000"));
    let time = r.param("timestamp").unwrap().parse::<i64>().unwrap();
    assert!((NOW..NOW + 60_000).contains(&time));
    assert!(r.body.is_empty());
    let (query, signature) = r.query.rsplit_once("&signature=").unwrap();
    assert!(!query.contains("signature="));
    let mut mac = Hmac::<Sha256>::new_from_slice(SECRET.as_bytes()).unwrap();
    mac.update(query.as_bytes());
    let expected: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(signature, expected);
}

async fn server(
    mx: bool,
    handler: impl Fn(&MockRequest) -> Reply + Send + Sync + 'static,
) -> MockServer {
    MockServer::start(move |r| match r.path.as_str() {
        "/api/v3/time" | "/api/v3/exchangeInfo" => {
            assert_eq!(r.method, "GET");
            assert!(
                r.param("signature").is_none()
                    && r.header("x-mbx-apikey").is_none()
                    && r.header("x-mexc-apikey").is_none()
            );
            if r.path.ends_with("/time") {
                ok(json!({"serverTime":NOW}))
            } else {
                ok(listing(mx))
            }
        }
        _ => {
            verify(r, mx);
            handler(r)
        }
    })
    .await
}

async fn exchange(mx: bool, lose: bool) -> MockServer {
    let state = Mutex::new((String::new(), false));
    server(mx,move|r|{
        let mut state=state.lock().unwrap();
        let (cid,canceled)=&mut *state;
        let number=if mx {json!("mxc-0123")}else{json!(123456789123456789_u64)};
        if r.path=="/api/v3/account"{
            return ok(json!({"balances":[{"asset":"BTC","free":"0","locked":"1"},
                {"asset":"USDT","free":"12.000000000000000001","locked":"0.75"}]}))
        }
        assert_eq!(r.param("symbol"),Some(MARKET));
        if r.method=="POST"{
            assert!(cid.is_empty(),"the order must only be submitted once");
            *cid=r.param("newClientOrderId").unwrap().into();
            assert_eq!(cid.len(),32);
            assert_eq!(r.param("type"),Some("LIMIT"));
            assert_eq!(r.param("side"),Some("BUY"));
            assert_eq!(r.param("quantity"),Some("0.001"));
            assert_eq!(r.param("price"),Some("60000"));
            assert_eq!(r.param("timeInForce"),if mx{None}else{Some("GTC")});
            assert_eq!(r.param("newOrderRespType"),if mx{None}else{Some("RESULT")});
        }
        let oid=if mx{"mxc-0123"}else{"123456789123456789"};
        if r.method=="DELETE"{
            assert!(!*canceled,"duplicate cancel");
            assert_eq!(r.param("orderId"),Some(oid));
            *canceled=true;
        }
        let mut data=json!({"symbol":MARKET,"orderId":number,"clientOrderId":*cid,"price":"60000.00",
            "origQty":"0.001","executedQty":"0","type":"LIMIT","timeInForce":"GTC",
            "status":if *canceled{"CANCELED"}else{"NEW"},"side":"BUY","time":NOW,"cummulativeQuoteQty":"0"});
        match (r.path.as_str(),r.method.as_str()){
            ("/api/v3/order","POST"|"DELETE") if lose=>Reply::Drop,
            ("/api/v3/order","POST") if mx=>ok(json!({"symbol":MARKET,"orderId":number,"price":"60000",
                "origQty":"0.001","type":"LIMIT","side":"BUY","transactTime":NOW})),
            ("/api/v3/order","POST"|"DELETE")=>ok(data),
            ("/api/v3/order","GET")=>{
                assert!(r.param("orderId")==Some(oid) || r.param("origClientOrderId")==Some(cid.as_str()));
                if mx{
                    data["Qty"]=data["origQty"].take();
                    data.as_object_mut().unwrap().remove("origQty");
                    data["cumulativeQuoteQty"]=data["cummulativeQuoteQty"].take();
                    data.as_object_mut().unwrap().remove("cummulativeQuoteQty");
                }
                ok(data)
            }
            ("/api/v3/openOrders","GET") if *canceled=>ok(json!([])),
            ("/api/v3/openOrders","GET")=>ok(json!([data])),
            _=>panic!("unrecognized route"),
        }
    }).await
}

fn buy() -> OrderRequest<()> {
    OrderRequest::limit(
        Side::Buy,
        PositionEffect::Open,
        "60000".parse().unwrap(),
        "0.001".parse().unwrap(),
    )
}

async fn lifecycle<V>(client: V, server: &MockServer, lose: bool)
where
    V: OrderQuery
        + OrderEntry<Instrument = SpotInstrument, OrderOptions = ()>
        + InstrumentCatalog
        + AccountRead,
{
    let p = client.instrument(MARKET).await.unwrap();
    if !lose {
        order_lifecycle(&client, &p, "60000".parse().unwrap(), buy().qty).await;
    } else {
        let prepared = client.prepare(&p, buy()).unwrap();
        let saved = serde_json::to_string(prepared.ticket()).unwrap();
        assert!(!saved.contains(KEY) && !saved.contains(SECRET));
        let SubmitOutcome::Unknown(t) = client.submit(prepared).await else {
            panic!("lost order receipt")
        };
        let restored: OrderTicket = serde_json::from_str(&saved).unwrap();
        assert_eq!(restored, t);
        let Lookup::Found {
            order,
            matched: MatchBasis::ExactId,
        } = client.lookup(&restored).await.unwrap()
        else {
            panic!("recovery")
        };
        assert_eq!(order.status, OrderStatus::Accepted);
        let SubmitOutcome::Unknown(cancel) = client.cancel(&order.reference).await else {
            panic!("lost cancel")
        };
        let Lookup::Found {
            order,
            matched: MatchBasis::ExactId,
        } = client.lookup(&cancel).await.unwrap()
        else {
            panic!("cancel recovery")
        };
        assert_eq!(order.status, OrderStatus::Canceled);
    }
    let cash = client.balances().await.unwrap();
    assert_eq!(cash[1].total, "12.750000000000000001".parse().unwrap());
    assert_eq!(
        client.buying_power(&p.id).await.unwrap(),
        "12.000000000000000001".parse().unwrap()
    );
    assert_eq!(server.requests_to("GET", "/api/v3/time").len(), 1);
    assert_eq!(server.requests_to("POST", "/api/v3/order").len(), 1);
    assert_eq!(server.requests_to("DELETE", "/api/v3/order").len(), 1);
}

#[tokio::test]
async fn binance_spot_lifecycle() {
    for loss in [false, true] {
        let server = exchange(false, loss).await;
        lifecycle(binance(&server), &server, loss).await;
    }
}
#[tokio::test]
async fn mexc_lifecycle() {
    for loss in [false, true] {
        let server = exchange(true, loss).await;
        lifecycle(mexc_client(&server), &server, loss).await;
    }
}

#[tokio::test]
async fn validates_venue_account_and_order_constraints_before_signing() {
    let server = exchange(false, false).await;
    let client = binance(&server);
    let public = binance_spot::Spot::new(config(&server)).unwrap();
    assert_eq!(
        public.balances().await.unwrap_err().kind,
        ErrorKind::Authentication
    );
    let p = client.instrument(MARKET).await.unwrap();
    let mut wrong = p.clone();
    wrong.id.venue = VenueId::new("binance-usdm");
    assert!(client.prepare(&wrong, buy()).is_err());
    for r in [
        OrderRequest {
            kind: OrderKind::Market,
            ..buy()
        },
        OrderRequest {
            kind: OrderKind::Limit("60000.001".parse().unwrap()),
            ..buy()
        },
        OrderRequest {
            qty: "0.000101".parse().unwrap(),
            ..buy()
        },
        OrderRequest {
            qty: "0.00001".parse().unwrap(),
            ..buy()
        },
        OrderRequest {
            kind: OrderKind::Limit("10".parse().unwrap()),
            ..buy()
        },
        OrderRequest {
            effect: PositionEffect::Reduce,
            ..buy()
        },
        OrderRequest {
            tif: TimeInForce::Day,
            ..buy()
        },
    ] {
        assert!(matches!(
            client.place(&p, r).await,
            SubmitOutcome::NotSent(_)
        ));
    }
    let other = binance_spot::Spot::authenticated(
        config(&server),
        binance_spot::Credentials::new("other", SECRET),
    )
    .unwrap();
    assert!(matches!(
        other.submit(client.prepare(&p, buy()).unwrap()).await,
        SubmitOutcome::NotSent(_)
    ));
    assert_eq!(server.requests().len(), 1);
    let SubmitOutcome::Accepted(ack) = client.place(&p, buy()).await else {
        panic!("expected receipt")
    };
    assert!(matches!(
        other.cancel(&ack.order).await,
        SubmitOutcome::NotSent(_)
    ));
    assert!(other.order(&ack.order).await.is_err());
    assert!(server.requests_to("DELETE", "/api/v3/order").is_empty());
}

#[tokio::test]
async fn uncertain_responses_do_not_trigger_a_second_order() {
    for (status, body, rejected) in [
        (400, r#"{"code":-1013,"msg":"v3-mock-secret"}"#, true),
        (
            400,
            r#"{"code":-2010,"msg":"Duplicate order sent."}"#,
            false,
        ),
        (500, r#"{"code":-1013}"#, false),
        (
            200,
            r#"{"symbol":"BTCUSDT","orderId":1,"clientOrderId":"wrong"}"#,
            false,
        ),
        (200, "[", false),
    ] {
        let server = server(false, move |r| {
            if r.method == "GET" {
                Reply::new(400, r#"{"code":-2013,"msg":"Order does not exist."}"#)
            } else {
                Reply::new(status, body)
            }
        })
        .await;
        let client = binance(&server);
        let p = client.instrument(MARKET).await.unwrap();
        let result = client.place(&p, buy()).await;
        let debug = format!("{result:?}");
        assert!(!debug.contains(SECRET) && !debug.contains(KEY));
        match result {
            SubmitOutcome::Rejected(e) if rejected => assert_eq!(e.0.kind, ErrorKind::Validation),
            SubmitOutcome::Unknown(t) if !rejected => {
                assert!(matches!(client.lookup(&t).await.unwrap(), Lookup::NotFound))
            }
            other => panic!("wrong classification {other:?}"),
        }
        assert_eq!(server.requests_to("POST", "/api/v3/order").len(), 1);
    }
}

#[tokio::test]
async fn refuse_clock_error_before_writing_and_refresh_after_skew() {
    let broken = MockServer::start(|r| match r.path.as_str() {
        "/api/v3/exchangeInfo" => ok(listing(false)),
        _ => ok(json!({"serverTime":0})),
    })
    .await;
    let client = binance(&broken);
    let p = client.instrument(MARKET).await.unwrap();
    assert!(matches!(
        client.place(&p, buy()).await,
        SubmitOutcome::NotSent(_)
    ));
    assert!(broken.requests_to("POST", "/api/v3/order").is_empty());

    let server = server(false, |r| match r.method.as_str() {
        "POST" => Reply::new(400, r#"{"code":-1021}"#),
        _ => ok(json!({"balances":[]})),
    })
    .await;
    let client = binance(&server);
    assert!(matches!(
        client.place(&p, buy()).await,
        SubmitOutcome::Unknown(_)
    ));
    client.balances().await.unwrap();
    assert_eq!(server.requests_to("GET", "/api/v3/time").len(), 2);
    assert_eq!(server.requests_to("POST", "/api/v3/order").len(), 1);
}

fn fill(id: &str, ts: i64, buy: bool) -> Value {
    json!({"symbol":MARKET,"id":id,"orderId":"1234","time":ts,"price":"62499.99","qty":"0.123456789123456789","isBuyer":buy})
}

#[tokio::test]
async fn complete_fill_history_splits_full_pages_and_preserves_both_sides() {
    let from = NOW - 1000;
    let server = server(true, move |r| {
        assert_eq!(r.path, "/api/v3/myTrades");
        assert_eq!(r.param("limit"), Some("1000"));
        let start = r.param("startTime").unwrap().parse::<i64>().unwrap();
        let end = r.param("endTime").unwrap().parse().unwrap();
        if start == from && end >= NOW {
            return ok(Value::Array(vec![fill("t-1", start, true); 1000]));
        }
        if start == from {
            ok(json!([fill("t-1", start, true), fill("t-1", start, false)]))
        } else {
            ok(json!([fill("t-3", end, false), fill("t-2", start, true)]))
        }
    })
    .await;
    let client = mexc_client(&server);
    let id = InstrumentId::new(client.id(), MARKET);
    let fills = client.fills(&id, Timestamp(from)).await.unwrap();
    assert_eq!(fills.len(), 4);
    assert!(fills.windows(2).all(|w| w[0].time <= w[1].time));
    assert_ne!(fills[0].side, fills[1].side);
    assert_eq!(fills[2].qty.to_string(), "0.123456789123456789");
    assert_eq!(fills[2].id.as_deref(), Some("t-2"));
    let pages = server.requests_to("GET", "/api/v3/myTrades");
    assert_eq!(pages.len(), 3);
    assert_eq!(
        pages[1].param("endTime").unwrap().parse::<i64>().unwrap() + 1,
        pages[2].param("startTime").unwrap().parse::<i64>().unwrap()
    );
    assert_eq!(
        client
            .fills(&id, Timestamp(NOW - 32 * 86400000))
            .await
            .unwrap_err()
            .kind,
        ErrorKind::Unsupported
    );
}

#[tokio::test]
async fn static_exchange_limits_apply_before_submission() {
    let s = exchange(false, false).await;
    let client = binance(&s);
    let p = client.instrument(MARKET).await.unwrap();
    let limit = |px: &str, qty: &str| {
        OrderRequest::limit(
            Side::Buy,
            PositionEffect::Open,
            px.parse().unwrap(),
            qty.parse().unwrap(),
        )
    };
    assert!(client.prepare(&p, limit("100000", "2")).is_ok());
    assert!(client.prepare(&p, limit("100000.01", "1")).is_err());
    assert!(client.prepare(&p, limit("1000", "20.00001")).is_err());
    assert!(client.prepare(&p, limit("100000", "2.00001")).is_err());
    assert_eq!(s.requests().len(), 1);

    for (flag, can_buy, can_sell) in [
        (1, true, true),
        (2, true, false),
        (3, false, true),
        (4, false, false),
        (9, false, false),
    ] {
        let s = MockServer::start(move |_| {
            let mut info = listing(true);
            info["symbols"][0]["tradeSideType"] = json!(flag.to_string());
            ok(info)
        })
        .await;
        let client = mexc_client(&s);
        let p = client.instrument(MARKET).await.unwrap();
        let sell = OrderRequest {
            side: Side::Sell,
            effect: PositionEffect::Reduce,
            ..buy()
        };
        assert_eq!(client.prepare(&p, buy()).is_ok(), can_buy);
        assert_eq!(client.prepare(&p, sell).is_ok(), can_sell);
        assert!(client.prepare(&p, limit("100000", "2.00001")).is_err());
        assert!(
            client
                .prepare(
                    &p,
                    OrderRequest {
                        tif: TimeInForce::Ioc,
                        ..buy()
                    }
                )
                .is_err()
        );
        assert_eq!(s.requests().len(), 1);
    }
}

#[tokio::test]
async fn binance_sell_limit_tif_and_partial_fill_use_the_original_market() {
    for (tif, name) in [(TimeInForce::Ioc, "IOC"), (TimeInForce::Fok, "FOK")] {
        let cid = Mutex::new(String::new());
        let s=server(false,move|r|{
            let mut client=cid.lock().unwrap();
            if r.method=="POST"{
                assert_eq!(r.param("side"),Some("SELL"));
                assert_eq!(r.param("timeInForce"),Some(name));
                *client=r.param("newClientOrderId").unwrap().to_string();
            }
            let (filled,total,status)=if name=="IOC"{("0.0005","30.25","EXPIRED")}else{("0.001","60.50","FILLED")};
            ok(json!({"symbol":MARKET,"orderId":777,"price":"60000","side":"SELL","type":"LIMIT","origQty":"0.001",
                "executedQty":filled,"cummulativeQuoteQty":total,"status":status,"time":NOW,"timeInForce":name,"clientOrderId":*client}))
        }).await;
        let client = binance(&s);
        let p = client.instrument(MARKET).await.unwrap();
        let sell = OrderRequest {
            tif,
            side: Side::Sell,
            effect: PositionEffect::Reduce,
            ..buy()
        };
        let SubmitOutcome::Accepted(ack) = client.place(&p, sell).await else {
            panic!("sell")
        };
        assert_eq!(ack.effective_tif, Some(tif));
        let order = client.order(&ack.order).await.unwrap();
        assert_eq!(order.average_price, Some("60500".parse().unwrap()));
        assert_eq!(order.side, Side::Sell);
        assert_eq!(order.effect, Some(PositionEffect::Reduce));
        assert!(order.status.is_terminal());
        let mut wrong = ack.order;
        wrong.instrument.code = "ETHUSDT".into();
        assert!(matches!(
            client.cancel(&wrong).await,
            SubmitOutcome::NotSent(_)
        ));
        assert!(s.requests_to("DELETE", "/api/v3/order").is_empty());
    }
}

#[tokio::test]
async fn lookup_rejects_unrelated_orders_and_inconsistent_quantities() {
    for field in [
        "symbol",
        "side",
        "price",
        "origQty",
        "clientOrderId",
        "executedQty",
        "Qty",
    ] {
        let s=server(true,move|r|{
            let mut data=json!({"symbol":MARKET,"orderId":"ab-123","time":NOW,"status":"NEW","type":"LIMIT",
                "side":"BUY","price":"60000","origQty":"0.001","executedQty":"0","clientOrderId":r.param("origClientOrderId")});
            data[field]=match field{"symbol"=>json!("ETHUSDT"),"side"=>json!("SELL"),_=>json!("9")};
            ok(data)
        }).await;
        let client = mexc_client(&s);
        let p = client.instrument(MARKET).await.unwrap();
        let prepared = client.prepare(&p, buy()).unwrap();
        assert_eq!(
            client.lookup(prepared.ticket()).await.unwrap_err().kind,
            ErrorKind::Decode
        );
        assert_eq!(s.requests_to("POST", "/api/v3/order").len(), 0);
    }
}

#[tokio::test]
async fn fill_pages_are_bounded_and_bad_history_is_never_returned_as_complete() {
    let s = server(false, |r| {
        let start = r.param("startTime").unwrap().parse::<i64>().unwrap();
        let end = r.param("endTime").unwrap().parse::<i64>().unwrap();
        assert!(end - start < 86_400_000);
        ok(json!([fill(&start.to_string(), start, true)]))
    })
    .await;
    let client = binance(&s);
    let id = InstrumentId::new(client.id(), MARKET);
    let since = Timestamp(NOW - 86_401_000);
    let fills = client.fills(&id, since).await.unwrap();
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].time, since);
    for duplicate in [true, false] {
        let s = server(false, move |_| {
            let trade = fill("24", NOW, true);
            if duplicate {
                ok(json!([trade, trade]))
            } else {
                ok(json!([trade, fill("25", NOW - 3000, true)]))
            }
        })
        .await;
        let c = binance(&s);
        assert_eq!(
            c.fills(&id, Timestamp(NOW - 1000)).await.unwrap_err().kind,
            ErrorKind::Decode
        );
    }
}

#[tokio::test]
async fn concurrent_private_reads_share_clock_and_reject_partial_balances() {
    let s=server(false,|_|ok(json!({"balances":[{"asset":"BTC","locked":"1","free":"9"},{"asset":"USDT","free":"1"}]}))).await;
    let c = binance(&s);
    let other = c.clone();
    let (a, b) = tokio::join!(c.balances(), other.balances());
    for result in [a, b] {
        assert_eq!(result.unwrap_err().kind, ErrorKind::Decode);
    }
    assert_eq!(s.requests_to("GET", "/api/v3/time").len(), 1);
}
