//! Latency of the parts between the caller and the network.
//!
//! Network parts run against a local mock server and include both directions of
//! the loopback interface, so they are upper bounds.

use std::hint::black_box;
use std::time::{Duration, Instant};

use cex_book::Book;
use cex_sdk::binance::{Config, Credentials, Environment, Usdm};
use cex_sdk::{
    InstrumentId, Level, MarketChannel, MarketStream, OrderEntry, OrderRequest, PerpInstrument,
    PositionEffect, Price, Qty, Side, SubmitOutcome, Timestamp,
};
use cex_testkit::mock::{MockServer, Reply};
use futures_util::StreamExt;

fn report(name: &str, mut samples: Vec<Duration>) {
    samples.sort();
    let at = |permille: usize| samples[(samples.len() - 1) * permille / 1000];
    println!(
        "{name:<44} p50 {:>10.1?}  p99 {:>10.1?}  max {:>10.1?}",
        at(500),
        at(990),
        at(1000)
    );
}

fn book() {
    let level = |price: u32, qty: u32| Level {
        price: Price::new(price.into()),
        qty: Qty::new(qty.into()),
    };
    let bids = (0..1000).map(|n| level(100_000 - n, 1));
    let asks = (0..1000).map(|n| level(100_001 + n, 1));
    let mut book = Book::new();
    book.reset(bids, asks);
    let mut samples = Vec::new();
    for round in 0..100_000_u32 {
        let change = level(100_000 - round * 7919 % 1000, round % 5);
        let start = Instant::now();
        black_box(&mut book).apply(Side::Buy, change);
        samples.push(start.elapsed());
    }
    report("apply one change to 1000 levels", samples);
}

async fn orders(server: &MockServer, instrument: &PerpInstrument) {
    let request = || {
        let (price, qty) = ("50000.1".parse().unwrap(), "0.010".parse().unwrap());
        OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty)
    };
    let mut client = connect(server);
    let mut samples = Vec::new();
    for _ in 0..20_000 {
        let start = Instant::now();
        let _ = black_box(client.prepare(instrument, request()));
        samples.push(start.elapsed());
    }
    report("prepare an order", samples);
    let mut samples = Vec::new();
    for round in 0..5_000 {
        // Each client has order limits of its own.
        if round % 250 == 0 {
            client = connect(server);
        }
        let start = Instant::now();
        let outcome = client.place(instrument, request()).await;
        assert!(matches!(outcome, SubmitOutcome::Accepted(_)), "{outcome:?}");
        // Without connecting and synchronizing the clock.
        if round % 250 > 0 {
            samples.push(start.elapsed());
        }
    }
    report("place an order, with response", samples);
}

fn connect(server: &MockServer) -> Usdm {
    let mut config = Config::new(Environment::Testnet);
    config.endpoints.rest = server.url();
    config.endpoints.market_ws = server.url().replace("http:", "ws:");
    config.credentials = Some(Credentials::new("bench", "key", "secret"));
    Usdm::new(config).unwrap()
}

async fn trades(server: &MockServer, client: &Usdm, id: InstrumentId) {
    let mut events = client
        .market_events(&[id], &[MarketChannel::Trades])
        .await
        .unwrap();
    let mut socket = server.accept().await;
    let mut samples = Vec::new();
    for number in 0..20_000 {
        let text = format!(
            r#"{{"stream":"btcusdt@aggTrade","data":{{"e":"aggTrade","E":5,"a":{number},
            "s":"BTCUSDT","p":"47176.80","q":"0.981","f":70,"l":71,"T":6,"m":true}}}}"#
        );
        let start = Instant::now();
        socket.send(text).await;
        black_box(events.next().await.unwrap().unwrap());
        samples.push(start.elapsed());
    }
    report("receive a trade, with sending it", samples);
}

#[tokio::main]
async fn main() {
    book();
    let server = MockServer::start(|request| {
        let body = match request.path.as_str() {
            "/fapi/v1/time" => r#"{"serverTime":1700000000000}"#,
            "/fapi/v1/exchangeInfo" => {
                r#"{"rateLimits":[],"symbols":[{"symbol":"BTCUSDT","contractType":"PERPETUAL",
                "status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
                "filters":[]}]}"#
            }
            _ => {
                r#"{"orderId":1,"symbol":"BTCUSDT","status":"NEW","clientOrderId":"c",
                "price":"50000.1","avgPrice":"0","origQty":"0.010","executedQty":"0",
                "timeInForce":"GTC","type":"LIMIT","side":"BUY","positionSide":"BOTH","time":1}"#
            }
        };
        Reply::new(200, body)
    })
    .await;
    let instrument = PerpInstrument {
        id: InstrumentId::new(Environment::Testnet.venue_id(), "BTCUSDT"),
        base: "BTC".into(),
        quote: "USDT".into(),
        settle: "USDT".into(),
        tick: "0.10".parse().unwrap(),
        step: "0.001".parse().unwrap(),
        min_qty: "0.001".parse().unwrap(),
        min_notional: None,
        updated_at: Timestamp(0),
    };
    trades(&server, &connect(&server), instrument.id.clone()).await;
    orders(&server, &instrument).await;
}
