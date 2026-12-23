//! Public market data. Response bodies follow what the live venue returned on
//! 2026-12-23.

mod common;

use cex_binance::{Config, Environment, Usdm};
use cex_core::{
    CandleRequest, ErrorKind, Instrument, InstrumentCatalog, InstrumentId, Interval, MarketData,
    OrderKind, SessionState, Side, Timestamp, TradingSessions, Venue,
};
use cex_testkit::mock::{MockServer, Reply};
use common::{btc, client, client_at, fixed};

const EXCHANGE_INFO: &str = r#"{
  "rateLimits": [
    {"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":1},
    {"rateLimitType":"ORDERS","interval":"MINUTE","intervalNum":1,"limit":1200},
    {"rateLimitType":"RAW_REQUESTS","interval":"MINUTE","intervalNum":5,"limit":9}],
  "symbols": [
    {"symbol":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING","baseAsset":"BTC",
     "quoteAsset":"USDT","marginAsset":"USDT","filters":[
      {"filterType":"PRICE_FILTER","minPrice":"556.80","maxPrice":"4529764","tickSize":"0.10"},
      {"filterType":"LOT_SIZE","maxQty":"1000","minQty":"0.001","stepSize":"0.001"},
      {"filterType":"MIN_NOTIONAL","notional":"50"},
      {"filterType":"POSITION_RISK_CONTROL","positionControlSide":"NONE"}]},
    {"symbol":"TSLAUSDT","contractType":"TRADIFI_PERPETUAL","status":"PENDING_TRADING",
     "baseAsset":"TSLA","quoteAsset":"USDT","marginAsset":"USDT","filters":[
      {"filterType":"PRICE_FILTER","tickSize":"0.01"},
      {"filterType":"LOT_SIZE","minQty":"0.01","stepSize":"0.01"}]},
    {"symbol":"OLDUSDT","contractType":"PERPETUAL","status":"SETTLING","baseAsset":"OLD",
     "quoteAsset":"USDT","marginAsset":"USDT","filters":[
      {"filterType":"PRICE_FILTER","tickSize":"0.01"},
      {"filterType":"LOT_SIZE","minQty":"1","stepSize":"1"}]},
    {"symbol":"BTCUSDT_270326","contractType":"CURRENT_QUARTER","status":"TRADING",
     "baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT","filters":[]},
    {"symbol":"NOFILTERS","contractType":"PERPETUAL","status":"TRADING","baseAsset":"X",
     "quoteAsset":"USDT","marginAsset":"USDT","filters":[]}]}"#;

#[tokio::test]
async fn lists_tradable_perpetuals_with_their_rules() {
    let server = fixed(200, EXCHANGE_INFO).await;
    let instruments = client(&server).instruments().await.unwrap();
    // Pending, settling, dated and rule-less products are left out.
    assert_eq!(instruments.len(), 1);
    let instrument = &instruments[0];
    assert_eq!(instrument.id, btc());
    assert_eq!(
        (instrument.base.as_str(), instrument.settle.as_str()),
        ("BTC", "USDT")
    );
    let now = Timestamp(0);
    let check = |price: &str, qty: &str| {
        let kind = OrderKind::Limit(price.parse().unwrap());
        instrument.check(&kind, qty.parse().unwrap(), now)
    };
    assert!(check("50000.1", "0.001").is_ok());
    assert!(check("50000.15", "0.001").is_err());
    assert!(check("50000.1", "0.0005").is_err());
    assert!(check("40000.1", "0.001").is_err());
}

#[tokio::test]
async fn adopts_the_published_rate_limits() {
    let server = fixed(200, EXCHANGE_INFO).await;
    let client = client(&server);
    client.instruments().await.unwrap();
    // The venue says one unit per minute, which is already used.
    let error = client.ticker(&btc()).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::RateLimited);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn finds_one_instrument_and_its_session() {
    let server = fixed(
        200,
        &EXCHANGE_INFO
            .replace("\"limit\":1}", "\"limit\":2400}")
            .leak()[..],
    )
    .await;
    let client = client(&server);
    assert_eq!(client.instrument("BTCUSDT").await.unwrap().id, btc());
    for code in ["NOPE", "OLDUSDT", "BTCUSDT_270326"] {
        let error = client.instrument(code).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::NotFound, "{code}");
    }
    let session = async |code: &str| client.session(&InstrumentId::new(client.id(), code)).await;
    assert_eq!(session("BTCUSDT").await.unwrap(), SessionState::Open);
    let pending = SessionState::Closed { next_open: None };
    assert_eq!(session("TSLAUSDT").await.unwrap(), pending);
    assert_eq!(session("OLDUSDT").await.unwrap(), pending);
    assert_eq!(session("NOPE").await.unwrap_err().kind, ErrorKind::NotFound);
}

#[tokio::test]
async fn reads_the_order_book() {
    let body = r#"{"lastUpdateId":12522406990735,"E":1797988762940,"T":1797988762936,
        "bids":[["47441.80","6.161"],["47441.70","0.006"]],
        "asks":[["47441.90","1.663"],["47442.00","0.005"]]}"#;
    let server = fixed(200, body).await;
    let client = client(&server);
    let book = client.order_book(&btc(), 1).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (1, 1));
    assert_eq!(book.bids[0].price, "47441.80".parse().unwrap());
    assert_eq!(book.asks[0].qty, "1.663".parse().unwrap());
    assert_eq!(book.time, Some(Timestamp(1797988762936)));
    client.order_book(&btc(), 51).await.unwrap();
    let limits: Vec<_> = server
        .requests()
        .iter()
        .map(|request| request.param("limit").unwrap().to_owned())
        .collect();
    assert_eq!(limits, ["5", "100"]);
    let error = client.order_book(&btc(), 0).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Validation);
}

#[tokio::test]
async fn returns_trades_newest_first() {
    let body = r#"[{"id":1,"price":"1.5","qty":"2","quoteQty":"3","time":10,"isBuyerMaker":true},
        {"id":2,"price":"1.6","qty":"3","quoteQty":"4.8","time":20,"isBuyerMaker":false}]"#;
    let server = fixed(200, body).await;
    let trades = client(&server).recent_trades(&btc(), 2).await.unwrap();
    let summary: Vec<_> = trades
        .iter()
        .map(|trade| {
            (
                trade.id.as_deref().unwrap(),
                trade.taker.unwrap(),
                trade.time.0,
            )
        })
        .collect();
    assert_eq!(summary, [("2", Side::Buy, 20), ("1", Side::Sell, 10)]);
}

#[tokio::test]
async fn reads_candles() {
    let body = r#"[[1797988740000,"47415.50","47441.90","47415.40","47435.40","37.990",
        1797988799999,"1802034.27600",1226,"25.154","1193158.00620","0"]]"#;
    let server = fixed(200, body).await;
    let request = CandleRequest {
        interval: Interval::H4,
        before: Some(Timestamp(1797988740001)),
        limit: 1,
    };
    let candles = client(&server).candles(&btc(), request).await.unwrap();
    assert_eq!(candles[0].start, Timestamp(1797988740000));
    assert_eq!(candles[0].low, "47415.40".parse().unwrap());
    assert_eq!(candles[0].volume, "37.990".parse().unwrap());
    let sent = &server.requests()[0];
    assert_eq!(
        sent.query,
        "symbol=BTCUSDT&interval=4h&limit=1&endTime=1797988740000"
    );
}

#[tokio::test]
async fn escapes_symbols_that_are_not_ascii() {
    let server = fixed(200, r#"{"symbol":"龙虾USDT","price":"1.5","time":7}"#).await;
    let client = client(&server);
    let id = InstrumentId::new(client.id(), "龙虾USDT");
    assert_eq!(
        client.ticker(&id).await.unwrap().last,
        "1.5".parse().unwrap()
    );
    assert_eq!(server.requests()[0].query, "symbol=%E9%BE%99%E8%99%BEUSDT");
}

#[tokio::test]
async fn refuses_instruments_of_another_environment() {
    let server = fixed(200, "{}").await;
    let id = InstrumentId::new(Environment::Live.venue_id(), "BTCUSDT");
    let error = client(&server).ticker(&id).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Validation);
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn classifies_query_errors() {
    let invalid = r#"{"code":-1121,"msg":"Invalid symbol."}"#;
    let cases = [
        (400, invalid, ErrorKind::Validation, Some("-1121")),
        (
            429,
            r#"{"code":-1003,"msg":"Too many requests"}"#,
            ErrorKind::RateLimited,
            Some("-1003"),
        ),
        (403, "<html>blocked</html>", ErrorKind::Permission, None),
        (
            502,
            "<html>bad gateway</html>",
            ErrorKind::Unavailable,
            None,
        ),
        (200, "<html>surprise</html>", ErrorKind::Decode, None),
    ];
    for (status, body, kind, code) in cases {
        let server = fixed(status, body).await;
        let error = client(&server).ticker(&btc()).await.unwrap_err();
        assert_eq!(
            (error.kind, error.venue_code.as_deref()),
            (kind, code),
            "{status}"
        );
    }
}

#[tokio::test]
async fn slows_down_as_the_venue_reports_usage() {
    let server = MockServer::start(|_| {
        Reply::new(200, r#"{"symbol":"BTCUSDT","price":"1","time":7}"#)
            .header("x-mbx-used-weight-1m", "2400")
    })
    .await;
    let client = client_at(&server.url());
    client.ticker(&btc()).await.unwrap();
    let error = client.ticker(&btc()).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::RateLimited);
    assert_eq!(server.requests().len(), 1);
}

/// Checks the real public API. Run with `--ignored`.
#[tokio::test]
#[ignore = "needs internet access"]
async fn reads_the_live_market() {
    let client = Usdm::new(Config::new(Environment::Live)).unwrap();
    assert!(client.instruments().await.unwrap().len() > 100);
    let btc = client.instrument("BTCUSDT").await.unwrap();
    let last = client.ticker(&btc.id).await.unwrap().last;
    let book = client.order_book(&btc.id, 20).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (20, 20));
    assert!(book.bids[0].price < book.asks[0].price);
    assert!(last.get() > rust_decimal::Decimal::ZERO);
    assert_eq!(client.recent_trades(&btc.id, 5).await.unwrap().len(), 5);
    let request = CandleRequest {
        interval: Interval::D1,
        before: None,
        limit: 3,
    };
    let candles = client.candles(&btc.id, request).await.unwrap();
    assert!(candles.len() == 3 && candles[0].start < candles[2].start);
    assert_eq!(client.session(&btc.id).await.unwrap(), SessionState::Open);
}
