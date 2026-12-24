//! One function must trade futures at Binance and stocks at KIS and Kiwoom
//! unchanged.

// The mock servers of the adapters.
#[path = "../../binance/tests/common/mod.rs"]
mod common;
#[path = "../../binance/tests/common/exchange.rs"]
#[allow(dead_code, reason = "this test injects no faults")]
mod exchange;
#[path = "../../kis/tests/common/mod.rs"]
mod kis;
#[path = "../../kiwoom/tests/common/mod.rs"]
mod kiwoom;

use cex_sdk::kis::Environment;
use cex_sdk::{
    Amendment, EquityInstrument, EquityKind, Instrument, MarketChannel, MarketEvent, MarketStream,
    OrderAmend, OrderEntry, OrderKind, OrderQuery, OrderRequest, OrderStatus, PositionEffect,
    Price, Qty, Rounding, Side, SubmitOutcome, TickTable, TimeInForce, Timestamp,
};
use exchange::Exchange;
use futures_util::StreamExt;
use kis::broker::Broker;
use serde_json::{Value, json};

fn accepted<T: std::fmt::Debug>(outcome: SubmitOutcome<T>) -> T {
    match outcome {
        SubmitOutcome::Accepted(value) => value,
        other => panic!("expected acceptance, got {other:?}"),
    }
}

/// Watches the book, buys at the bid, amends, cancels, buys at the ask and
/// sells everything. `trade` lets the order with this position trade.
async fn round_trip<V>(
    venue: &V,
    instrument: &V::Instrument,
    qty: Qty,
    trade: impl Fn(&str),
) -> Option<TimeInForce>
where
    V: MarketStream + OrderEntry + OrderAmend + OrderQuery,
{
    let id = instrument.id().clone();
    let order = |side, effect, price| OrderRequest::limit(side, effect, price, qty);
    let buy = |price| order(Side::Buy, PositionEffect::Open, price);
    let books = venue.market_events(std::slice::from_ref(&id), &[MarketChannel::Book]);
    let Some(Ok(MarketEvent::Book(book))) = books.await.unwrap().next().await else {
        panic!("expected an order book");
    };
    let (bid, ask) = (book.bids[0].price, book.asks[0].price);

    let ack = accepted(venue.place(instrument, buy(bid)).await);
    let resting = venue.order(&ack.order).await.unwrap();
    assert_eq!(resting.status, OrderStatus::Accepted);

    let lower = Price::new(bid.get() * "0.99".parse::<Price>().unwrap().get());
    let price = instrument.round_price(lower, Rounding::Floor).unwrap();
    let change = Amendment { price, qty };
    let amended = accepted(venue.amend(instrument, &resting, change).await).order;
    let changed = venue.order(&amended).await.unwrap();
    assert_eq!(changed.kind, Some(OrderKind::Limit(price)));
    accepted(venue.cancel(&amended).await);
    let canceled = venue.order(&amended).await.unwrap();
    assert_eq!(canceled.status, OrderStatus::Canceled);

    let bought = accepted(venue.place(instrument, buy(ask)).await).order;
    trade(bought.order_id.as_str());
    let filled = venue.order(&bought).await.unwrap();
    assert_eq!((filled.status, filled.filled), (OrderStatus::Filled, qty));

    let sell = order(Side::Sell, PositionEffect::Reduce, bid);
    let sold = accepted(venue.place(instrument, sell).await).order;
    trade(sold.order_id.as_str());
    let sold = venue.order(&sold).await.unwrap();
    assert_eq!((sold.status, sold.side), (OrderStatus::Filled, Side::Sell));
    assert!(venue.open_orders(Some(&id)).await.unwrap().is_empty());
    ack.effective_tif
}

#[tokio::test]
async fn trades_futures_at_binance() {
    let exchange = Exchange::start().await;
    let client = common::client(&exchange.server);
    let qty = "0.010".parse().unwrap();
    let trade = |number: &str| exchange.fill(number.parse().unwrap(), "0.010");
    let instrument = common::instrument();
    let run = round_trip(&client, &instrument, qty, trade);
    let (tif, _socket) = tokio::join!(run, exchange.server.accept());
    assert_eq!(tif, Some(TimeInForce::Gtc));
}

#[tokio::test]
async fn trades_stocks_at_kis() {
    let now = cex_runtime::Clock::new().now();
    let (date, time) = kis::korean(now);
    let broker = Broker::start(date, time).await;
    let mut config = kis::config(&broker.server, Environment::Live);
    config.endpoints.stream = broker.server.url().replace("http:", "ws:");
    let client = cex_sdk::kis::Kis::new(config).unwrap();
    let price = |text: &str| text.parse().unwrap();
    let instrument = EquityInstrument {
        id: kis::samsung(),
        name: "삼성전자".into(),
        market: "KOSPI".into(),
        kind: EquityKind::Stock,
        ticks: TickTable::new(vec![(price("0"), price("100"))]).unwrap(),
        lot: "1".parse().unwrap(),
        price_limits: None,
        halted: false,
        updated_at: Timestamp(0),
    };
    let serve = async {
        let mut socket = broker.server.accept().await;
        let request: Value = serde_json::from_str(&socket.receive().await.unwrap()).unwrap();
        let input = &request["body"]["input"];
        let confirmation = json!({
            "header": {"tr_id": input["tr_id"], "tr_key": input["tr_key"]},
            "body": {"rt_cd": "0", "msg_cd": "OPSP0000", "msg1": "SUBSCRIBE SUCCESS"},
        });
        socket.send(confirmation.to_string()).await;
        let mut fields = vec!["0"; 59];
        (fields[0], fields[1]) = ("005930", "100000");
        (fields[3], fields[13], fields[23], fields[33]) = ("70100", "70000", "5", "5");
        let book = format!("0|H0STASP0|001|{}", fields.join("^"));
        socket.send(book).await;
        socket
    };
    let trade = |number: &str| {
        broker.edit(number.parse().unwrap(), |row| {
            (row.filled, row.rest) = (row.qty, 0);
        });
    };
    let run = round_trip(&client, &instrument, "3".parse().unwrap(), trade);
    let (tif, _socket) = tokio::join!(run, serve);
    assert_eq!(tif, Some(TimeInForce::Day));
}

#[tokio::test]
async fn trades_stocks_at_kiwoom() {
    let now = cex_runtime::Clock::new().now();
    let (date, time) = kiwoom::korean(now);
    let broker = kiwoom::broker::Broker::start(date, time).await;
    let client = kiwoom::client(&broker.server);
    let serve = async {
        let mut socket = broker.server.accept().await;
        for name in ["LOGIN", "REG"] {
            let request: Value = serde_json::from_str(&socket.receive().await.unwrap()).unwrap();
            assert_eq!(request["trnm"], name);
            let answer = json!({"trnm": name, "return_code": 0, "return_msg": ""});
            socket.send(answer.to_string()).await;
        }
        let mut values = serde_json::Map::from_iter([("21".to_owned(), "100000".into())]);
        for field in 41..=80 {
            let value = match field {
                41 => "-70100",
                51 => "-70000",
                61 | 71 => "5",
                _ => "0",
            };
            values.insert(field.to_string(), value.into());
        }
        let data = json!([{"type": "0D", "name": "", "item": "005930", "values": values}]);
        let book = json!({"trnm": "REAL", "data": data});
        socket.send(book.to_string()).await;
        socket
    };
    let trade = |number: &str| {
        broker.edit(number.parse().unwrap(), |row| {
            (row.filled, row.rest) = (row.qty, 0);
        });
    };
    let instrument = kiwoom::instrument();
    let run = round_trip(&client, &instrument, "3".parse().unwrap(), trade);
    let (tif, _socket) = tokio::join!(run, serve);
    assert_eq!(tif, Some(TimeInForce::Day));
}

/// Reading a quote uses the same traits as futures and stocks, without
/// requiring trading permissions.
#[allow(dead_code, reason = "all spot features are optional")]
async fn read_spot<V: cex_sdk::MarketData<Instrument = cex_sdk::SpotInstrument>>(
    client: &V,
    code: &str,
) {
    let id = cex_sdk::InstrumentId::new(client.id(), code);
    let ticker = client.ticker(&id).await.unwrap();
    assert_eq!(ticker.instrument, id);
    assert_eq!(ticker.last, "101.25".parse().unwrap());
    let foreign = cex_sdk::InstrumentId::new(cex_sdk::VenueId::new("binance-usdm"), code);
    assert_eq!(
        client.ticker(&foreign).await.unwrap_err().kind,
        cex_sdk::ErrorKind::Validation
    );
}

macro_rules! spot_quote {
    ($feature:literal,$venue:ident,$code:literal,$path:literal,$response:expr) => {
        #[cfg(feature=$feature)]
        #[tokio::test]
        async fn $venue() {
            use cex_sdk::$venue::{Config, Spot};
            use cex_testkit::mock::{MockServer, Reply};
            let server = MockServer::start(|req| {
                assert_eq!(req.method, "GET");
                assert_eq!(req.path, $path);
                assert!(
                    req.query.contains($code)
                        || req.path.contains($code)
                        || req.path.contains("ticker_new/KRW/BTC")
                );
                Reply::new(200, $response.to_string())
            })
            .await;
            let client = Spot::new(Config {
                rest: Some(server.url()),
                ..Config::default()
            })
            .unwrap();
            read_spot(&client, $code).await;
            assert_eq!(server.requests().len(), 1);
        }
    };
}

spot_quote!(
    "binance-spot",
    binance_spot,
    "BTCUSDT",
    "/api/v3/ticker/price",
    json!({"symbol":"BTCUSDT","price":"101.25"})
);
spot_quote!(
    "mexc",
    mexc,
    "BTCUSDT",
    "/api/v3/ticker/price",
    json!({"symbol":"BTCUSDT","price":"101.25"})
);
spot_quote!(
    "upbit",
    upbit,
    "KRW-BTC",
    "/v1/ticker",
    json!([{"market":"KRW-BTC","trade_price":101.25,"trade_timestamp":1000}])
);
spot_quote!(
    "bithumb",
    bithumb,
    "KRW-BTC",
    "/v1/ticker",
    json!([{"market":"KRW-BTC","trade_price":101.25,"trade_timestamp":1000}])
);
spot_quote!(
    "coinone",
    coinone,
    "KRW-BTC",
    "/public/v2/ticker_new/KRW/BTC",
    json!({"result":"success","tickers":[{"last":"101.25","timestamp":1000,"quote_currency":"krw","target_currency":"btc"}]})
);
spot_quote!(
    "korbit",
    korbit,
    "btc_krw",
    "/v2/tickers",
    json!({"success":true,"data":[{"symbol":"btc_krw","close":"101.25","lastTradedAt":1000}]})
);
spot_quote!(
    "okx",
    okx,
    "BTC-USDT",
    "/api/v5/market/ticker",
    json!({"code":"0","data":[{"instId":"BTC-USDT","last":"101.25","ts":"1000"}]})
);
spot_quote!(
    "bybit",
    bybit,
    "BTCUSDT",
    "/v5/market/tickers",
    json!({"retCode":0,"result":{"list":[{"symbol":"BTCUSDT","lastPrice":"101.25"}]}})
);
spot_quote!(
    "bitget",
    bitget,
    "BTCUSDT",
    "/api/v3/market/tickers",
    json!({"code":"00000","data":[{"symbol":"BTCUSDT","lastPrice":"101.25","ts":"1000"}]})
);
spot_quote!(
    "coinbase",
    coinbase,
    "BTC-USD",
    "/products/BTC-USD",
    json!({"product_id":"BTC-USD","product_type":"SPOT","price":"101.25"})
);
spot_quote!(
    "gateio",
    gateio,
    "BTC_USDT",
    "/tickers",
    json!([{"currency_pair":"BTC_USDT","last":"101.25"}])
);
spot_quote!(
    "htx",
    htx,
    "btcusdt",
    "/market/detail/merged",
    json!({"status":"ok","tick":{"close":101.25},"ts":1000})
);
spot_quote!(
    "kraken",
    kraken,
    "XBTUSD",
    "/Ticker",
    json!({"error":[],"result":{"XXBTZUSD":{"c":["101.25","1"]}}})
);
spot_quote!(
    "kucoin",
    kucoin,
    "BTC-USDT",
    "/api/v1/market/orderbook/level1",
    json!({"code":"200000","data":{"price":"101.25","time":1000}})
);
spot_quote!(
    "cryptocom",
    cryptocom,
    "BTC_USDT",
    "/get-tickers",
    json!({"code":0,"result":{"data":[{"i":"BTC_USDT","a":"101.25","t":1000}]}})
);
