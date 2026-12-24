//! Public exchange protocol regressions.
use cex_sdk::*;
use cex_testkit::mock::{MockServer, Reply};
use serde_json::json;

fn config(server: &MockServer) -> upbit::Config {
    upbit::Config {
        rest: Some(server.url()),
        ..Default::default()
    }
}

#[tokio::test]
async fn exact_decimals_and_empty_levels() {
    let server = MockServer::start(|request| match request.path.as_str() {
        "/v1/orderbook" => Reply::new(
            200,
            r#"[{"market":"KRW-BTC","timestamp":10,"orderbook_units":[
            {"ask_price":104,"ask_size":1,"bid_price":101,"bid_size":0},
            {"ask_price":103,"ask_size":0.123456789123456789,"bid_price":100,"bid_size":1e-8}
        ]}]"#,
        ),
        "/v1/market/all" => Reply::new(200, r#"[{"market":"KRW-BTC"}]"#),
        _ => Reply::new(404, ""),
    })
    .await;
    let client = bithumb::Spot::new(config(&server)).unwrap();
    let pair = client.instrument("KRW-BTC").await.unwrap();
    assert_eq!((&*pair.base, &*pair.quote), ("BTC", "KRW"));
    assert_eq!(
        pair.round_qty("1.000000009".parse().unwrap(), Rounding::Floor),
        Some("1".parse().unwrap())
    );
    let book = client.order_book(&pair.id, 1).await.unwrap();
    assert_eq!(book.bids.len(), 1);
    assert_eq!(book.bids[0].qty.to_string(), "0.00000001");
    assert_eq!(book.asks[0].qty.to_string(), "0.123456789123456789");
    assert_eq!(book.asks[0].price.to_string(), "103");
}

#[tokio::test]
async fn kucoin_has_optional_minimum_nanoseconds_and_nonstandard_candle_order() {
    let server =
        MockServer::start(|req| {
            match req.path.as_str(){
        "/api/v2/symbols"=>Reply::new(200,json!({"code":"200000","data":[
          {"symbol":"BTC-EUR","baseCurrency":"BTC","quoteCurrency":"EUR","baseMinSize":"0.1",
          "priceIncrement":"0.01","baseIncrement":"0.01","enableTrading":true,"minFunds":null},
          {"enableTrading":false}
        ]}).to_string()),
        "/api/v1/market/histories"=>Reply::new(200,r#"{"code":"200000","data":[
            {"time":1798111529116000000,"price":"100","size":"1","side":"buy"},
            {"time":1798111529316123456,"price":"101","size":"2","side":"sell"}]}"#),
        "/api/v1/market/candles"=>{
            assert_eq!(req.param("type"),Some("1min"));
            assert_eq!(req.param("endAt"),Some("1798111499"));
            Reply::new(200,r#"{"code":"200000","data":[
            ["1798111500","6","6","7","2","5","11"],
            ["1798111440","4","5","7","2","3","11"],
            ["1798111380","3","5","7","2","1","9"] ]}"#)
        }
        _=>Reply::new(404,""),
    }
        })
        .await;
    let client = kucoin::Spot::new(config(&server)).unwrap();
    let p = client.instrument("BTC-EUR").await.unwrap();
    assert!(p.min_notional.is_none());
    assert!(
        p.check(
            &OrderKind::Limit("10.001".parse().unwrap()),
            "1".parse().unwrap(),
            p.updated_at
        )
        .is_err()
    );
    let trades = client.recent_trades(&p.id, 1).await.unwrap();
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].time, Timestamp(1798111529316));
    assert_eq!(trades[0].taker, Some(Side::Sell));
    let bars = client
        .candles(
            &p.id,
            CandleRequest {
                interval: Interval::M1,
                before: Some(Timestamp(1798111500000)),
                limit: 2,
            },
        )
        .await
        .unwrap();
    assert_eq!(bars.len(), 2);
    assert!(bars[0].start < bars[1].start);
    let c = bars[1];
    assert_eq!(
        [c.open, c.high, c.low, c.close].map(|p| p.to_string()),
        ["4", "7", "2", "5"]
    );
    assert_eq!(c.volume.to_string(), "3");
}

#[tokio::test]
async fn coinone_rounds_the_request_count_then_truncates_the_result() {
    let server = MockServer::start(|r| {
        assert_eq!(r.param("size"), Some("10"));
        Reply::new(
            200,
            r#"{"result":"success","quote_currency":"KRW","target_currency":"BTC","transactions":[
            {"id":"1","timestamp":11,"price":"2","qty":"3","is_seller_maker":true},
            {"id":"2","timestamp":12,"price":"3","qty":"4","is_seller_maker":false}]}"#,
        )
    })
    .await;
    let client = coinone::Spot::new(config(&server)).unwrap();
    let id = InstrumentId::new(client.id(), "KRW-BTC");
    let trades = client.recent_trades(&id, 1).await.unwrap();
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].id.as_deref(), Some("2"));
    assert_eq!(trades[0].taker, Some(Side::Sell));
}

#[tokio::test]
async fn rejects_malformed_requests_and_responses() {
    let server = MockServer::start(|r| match r.param("symbol") {
        Some("BTCUSDT") => Reply::new(
            200,
            r#"{"retCode":0,"result":{"list":[{"symbol":"ETHUSDT","lastPrice":"1"}]}}"#,
        ),
        Some("ETHUSDT") => Reply::new(200, r#"{"retCode":999,"retMsg":"do-not-echo"}"#),
        _ => Reply::new(429, "do-not-echo"),
    })
    .await;
    let client = bybit::Spot::new(config(&server)).unwrap();
    let id = |code: &str| InstrumentId::new(client.id(), code);
    for code in ["", "..", "BTC/USD", "BTC?symbol=ETH"] {
        assert_eq!(
            client.ticker(&id(code)).await.unwrap_err().kind,
            ErrorKind::Validation
        );
    }
    assert!(client.order_book(&id("BTCUSDT"), 0).await.is_err());
    assert!(server.requests().is_empty());
    for (code, kind) in [
        ("BTCUSDT", ErrorKind::Decode),
        ("ETHUSDT", ErrorKind::Venue),
        ("THROTTLE", ErrorKind::RateLimited),
    ] {
        let error = client.ticker(&id(code)).await.unwrap_err();
        assert_eq!(error.kind, kind);
        assert!(!format!("{error:?}").contains("do-not-echo"));
    }
}

#[tokio::test]
async fn bithumb_cutoff_is_korean_local_time() {
    let server = MockServer::start(|r| {
        assert_eq!(r.param("to"), Some("2026-12-24T19%3A10%3A00"));
        Reply::new(200, "[]")
    })
    .await;
    let client = bithumb::Spot::new(config(&server)).unwrap();
    let id = InstrumentId::new(client.id(), "KRW-BTC");
    client
        .candles(
            &id,
            CandleRequest {
                interval: Interval::M1,
                before: Some(Timestamp(1798107000000)),
                limit: 3,
            },
        )
        .await
        .unwrap();
}

#[cfg(feature = "mexc")]
#[tokio::test]
async fn mexc_needs_both_ends_of_the_window() {
    let server = MockServer::start(|r| {
        assert_eq!(r.param("startTime"), Some("1798106820000"));
        assert_eq!(r.param("endTime"), Some("1798106999999"));
        Reply::new(200, "[]")
    })
    .await;
    let client = mexc::Spot::new(config(&server)).unwrap();
    let id = InstrumentId::new(client.id(), "BTCUSDT");
    client
        .candles(
            &id,
            CandleRequest {
                interval: Interval::M1,
                before: Some(Timestamp(1798107000000)),
                limit: 3,
            },
        )
        .await
        .unwrap();
}
