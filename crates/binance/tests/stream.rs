//! Market data streams against a mock venue.

mod common;

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use cex_binance::{Config, Environment, Usdm};
use cex_core::{
    ErrorKind, EventStream, GapReason, InstrumentId, MarketChannel, MarketEvent, MarketStream,
    OrderBook, Side, Timestamp,
};
use cex_testkit::mock::{MockServer, MockSocket, Reply};
use common::{btc, client, fixed};
use futures_util::StreamExt;
use tokio::time::timeout;

const BOOK: &[MarketChannel] = &[MarketChannel::Book];
const TRADES: &[MarketChannel] = &[MarketChannel::Trades];

/// Serves one snapshot after the other and repeats the last one.
async fn venue(snapshots: &[(u16, &str)]) -> MockServer {
    let snapshots: VecDeque<_> = snapshots
        .iter()
        .map(|(status, body)| Reply::new(*status, *body))
        .collect();
    let snapshots = Mutex::new(snapshots);
    MockServer::start(move |request| match request.path.as_str() {
        "/fapi/v1/exchangeInfo" => Reply::new(
            200,
            r#"{"rateLimits":[],"symbols":[{"symbol":"BTCUSDT","contractType":"PERPETUAL",
                "status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
                "filters":[]}]}"#,
        ),
        "/fapi/v1/depth" => {
            let mut snapshots = snapshots.lock().unwrap();
            match snapshots.len() {
                1 => snapshots[0].clone(),
                _ => snapshots.pop_front().unwrap(),
            }
        }
        other => panic!("unexpected {other}"),
    })
    .await
}

/// Snapshot with one bid at 10 and one ask at 11.
const AT_100: (u16, &str) = (
    200,
    r#"{"lastUpdateId":100,"T":1,"bids":[["10","1"]],"asks":[["11","1"]]}"#,
);
const AT_200: (u16, &str) = (
    200,
    r#"{"lastUpdateId":200,"T":2,"bids":[["20","2"]],"asks":[["21","2"]]}"#,
);

/// Changes the best bid quantity to `qty`.
fn update(first: i64, last: i64, previous: i64, qty: u32) -> String {
    format!(
        r#"{{"stream":"btcusdt@depth@100ms","data":{{"e":"depthUpdate","E":5,"T":5,"s":"BTCUSDT",
        "U":{first},"u":{last},"pu":{previous},"b":[["10","{qty}"]],"a":[]}}}}"#
    )
}

fn trade(id: i64) -> String {
    format!(
        r#"{{"stream":"btcusdt@aggTrade","data":{{"e":"aggTrade","E":5,"a":{id},"s":"BTCUSDT",
        "p":"47176.80","q":"0.981","f":70,"l":7{id},"T":6,"m":true}}}}"#
    )
}

async fn open(server: &MockServer, channels: &[MarketChannel]) -> EventStream<MarketEvent> {
    client(server)
        .market_events(&[btc()], channels)
        .await
        .unwrap()
}

async fn next(events: &mut EventStream<MarketEvent>) -> MarketEvent {
    timeout(Duration::from_secs(5), events.next())
        .await
        .expect("an event must arrive")
        .expect("the stream must stay open")
        .unwrap()
}

async fn next_book(events: &mut EventStream<MarketEvent>) -> OrderBook {
    match next(events).await {
        MarketEvent::Book(book) => book,
        other => panic!("expected a book, got {other:?}"),
    }
}

/// Reads a book and returns the quantity of its best bid.
async fn next_qty(events: &mut EventStream<MarketEvent>) -> String {
    next_book(events).await.bids[0].qty.to_string()
}

async fn expect_gap(
    events: &mut EventStream<MarketEvent>,
    reason: GapReason,
    instrument: Option<InstrumentId>,
) {
    assert_eq!(next(events).await, MarketEvent::Gap { reason, instrument });
}

/// Opens a book stream that has already delivered its first snapshot.
async fn synced(snapshots: &[(u16, &str)]) -> (MockServer, MockSocket, EventStream<MarketEvent>) {
    let server = venue(snapshots).await;
    let mut events = open(&server, BOOK).await;
    let socket = server.accept().await;
    assert_eq!(next_qty(&mut events).await, "1");
    (server, socket, events)
}

#[tokio::test]
async fn follows_the_book() {
    let (_server, mut socket, mut events) = synced(&[AT_100]).await;
    assert_eq!(socket.request.path, "/public/stream");
    assert_eq!(socket.request.query, "streams=btcusdt@depth@100ms");
    // Already part of the snapshot.
    socket.send(update(80, 90, 79, 7)).await;
    socket.send(update(95, 105, 90, 3)).await;
    let book = next_book(&mut events).await;
    assert_eq!(book.instrument, btc());
    assert_eq!(book.bids[0].qty, "3".parse().unwrap());
    assert_eq!(book.asks[0].price, "11".parse().unwrap());
    assert_eq!(book.time, Some(Timestamp(5)));
    // Identifiers may skip numbers as long as the chain is intact.
    socket.send(update(150, 160, 105, 4)).await;
    assert_eq!(next_qty(&mut events).await, "4");
}

/// The last change of a quiet instrument may be older than the connection.
#[tokio::test]
async fn joins_an_update_that_follows_the_snapshot_directly() {
    let (server, mut socket, mut events) = synced(&[AT_100, AT_200]).await;
    socket.send(update(130, 140, 100, 3)).await;
    assert_eq!(next_qty(&mut events).await, "3");
    assert_eq!(server.requests_to("GET", "/fapi/v1/depth").len(), 1);
}

#[tokio::test]
async fn keeps_updates_that_arrive_before_the_snapshot() {
    let error = r#"{"code":-1000,"msg":"An unknown error occurred."}"#;
    let server = venue(&[(400, error), AT_100]).await;
    let mut events = open(&server, BOOK).await;
    let mut socket = server.accept().await;
    socket.send(update(95, 105, 90, 3)).await;
    socket.send(update(106, 110, 105, 4)).await;
    assert_eq!(next_qty(&mut events).await, "4");
    assert_eq!(server.requests_to("GET", "/fapi/v1/depth").len(), 2);
}

#[tokio::test]
async fn replaces_a_snapshot_that_is_too_old() {
    let (_server, mut socket, mut events) = synced(&[AT_100, AT_200]).await;
    socket.send(update(195, 205, 190, 3)).await;
    // The first book was outdated, so nobody may go on using it.
    expect_gap(&mut events, GapReason::Sequence, Some(btc())).await;
    assert_eq!(next_book(&mut events).await.bids.len(), 2);
}

#[tokio::test]
async fn starts_over_after_a_skipped_update() {
    let (_server, mut socket, mut events) = synced(&[AT_100, AT_200]).await;
    socket.send(update(95, 105, 90, 3)).await;
    assert_eq!(next_qty(&mut events).await, "3");
    socket.send(update(120, 130, 110, 4)).await;
    expect_gap(&mut events, GapReason::Sequence, Some(btc())).await;
    assert_eq!(next_qty(&mut events).await, "2");
}

#[tokio::test]
async fn starts_over_after_a_reconnect() {
    let (server, socket, mut events) = synced(&[AT_100, AT_200]).await;
    drop(socket);
    expect_gap(&mut events, GapReason::Disconnected, None).await;
    let _socket = server.accept().await;
    expect_gap(&mut events, GapReason::Reconnected, None).await;
    assert_eq!(next_qty(&mut events).await, "2");
}

#[tokio::test]
async fn reports_trades_and_missing_ones() {
    let server = venue(&[AT_100]).await;
    let mut events = open(&server, TRADES).await;
    let mut socket = server.accept().await;
    assert_eq!(socket.request.path, "/market/stream");
    assert_eq!(socket.request.query, "streams=btcusdt@aggTrade");
    socket.send(trade(1)).await;
    let MarketEvent::Trade(first) = next(&mut events).await else {
        panic!("expected a trade");
    };
    assert_eq!(first.id.as_deref(), Some("71"));
    assert_eq!(first.taker, Some(Side::Sell));
    assert_eq!(first.price, "47176.80".parse().unwrap());
    assert_eq!(first.time, Timestamp(6));
    socket.send(trade(2)).await;
    assert!(matches!(next(&mut events).await, MarketEvent::Trade(_)));
    socket.send(trade(5)).await;
    expect_gap(&mut events, GapReason::Sequence, Some(btc())).await;
    assert!(matches!(next(&mut events).await, MarketEvent::Trade(_)));
    socket.send("surprise").await;
    expect_gap(&mut events, GapReason::Undecodable, None).await;
}

#[tokio::test]
async fn merges_channels_and_ignores_duplicates() {
    let server = venue(&[AT_100]).await;
    let channels = [MarketChannel::Book, MarketChannel::Trades];
    let mut events = client(&server)
        .market_events(&[btc(), btc()], &channels)
        .await
        .unwrap();
    let (mut one, mut two) = (server.accept().await, server.accept().await);
    assert!(!format!("{}{}", one.request.query, two.request.query).contains('/'));
    assert!(matches!(next(&mut events).await, MarketEvent::Book(_)));
    let trades = match one.request.path.as_str() {
        "/market/stream" => &mut one,
        _ => &mut two,
    };
    trades.send(trade(1)).await;
    assert!(matches!(next(&mut events).await, MarketEvent::Trade(_)));
}

/// Binance accepts unknown stream names and then stays silent.
#[tokio::test]
async fn refuses_streams_that_would_stay_silent() {
    let server = venue(&[AT_100]).await;
    let client = client(&server);
    let unknown = InstrumentId::new(Environment::Testnet.venue_id(), "NOPEUSDT");
    let live = InstrumentId::new(Environment::Live.venue_id(), "BTCUSDT");
    let cases: [(&[InstrumentId], &[MarketChannel]); 4] = [
        (&[unknown], TRADES),
        (&[live], TRADES),
        (&[], TRADES),
        (&[btc()], &[]),
    ];
    for (ids, channels) in cases {
        let result = client.market_events(ids, channels).await;
        let error = result.err().expect("the request must be refused");
        assert!(
            matches!(error.kind, ErrorKind::Validation | ErrorKind::NotFound),
            "{error:?}"
        );
    }
}

#[tokio::test]
#[ignore = "needs internet access"]
async fn streams_from_both_environments() {
    let check = |environment: Environment| async move {
        let client = Usdm::new(Config::new(environment)).unwrap();
        let id = InstrumentId::new(environment.venue_id(), "BTCUSDT");
        let channels = [MarketChannel::Book, MarketChannel::Trades];
        let mut events = client.market_events(&[id], &channels).await.unwrap();
        let (mut books, mut trades) = (0, 0);
        let watch = async {
            while books < 50 || trades < 1 {
                match events.next().await.unwrap().unwrap() {
                    MarketEvent::Book(book) => {
                        books += 1;
                        assert_eq!(book.bids.len(), 20);
                        assert!(book.bids[0].price < book.asks[0].price, "{book:?}");
                    }
                    MarketEvent::Trade(_) => trades += 1,
                    other => panic!("{environment:?}: {other:?}"),
                }
            }
        };
        timeout(Duration::from_secs(50), watch)
            .await
            .unwrap_or_else(|_| panic!("{environment:?}: {books} books, {trades} trades"));
    };
    tokio::join!(check(Environment::Live), check(Environment::Testnet));
}

/// Reports are only complete when both connections work.
#[tokio::test]
async fn merged_channels_reconnect_together() {
    let server = venue(&[AT_100]).await;
    let channels = [MarketChannel::Book, MarketChannel::Trades];
    let mut events = client(&server)
        .market_events(&[btc()], &channels)
        .await
        .unwrap();
    let (one, two) = (server.accept().await, server.accept().await);
    assert!(matches!(next(&mut events).await, MarketEvent::Book(_)));
    drop((one, two));
    expect_gap(&mut events, GapReason::Disconnected, None).await;
    let _sockets = (server.accept().await, server.accept().await);
    // The second loss may be noticed after the first connection has returned,
    // but the two states always alternate.
    let mut connected = false;
    while let Ok(event) = timeout(Duration::from_millis(500), events.next()).await {
        match event.unwrap().unwrap() {
            MarketEvent::Book(_) => {}
            MarketEvent::Gap { reason, .. } => {
                let expected = match connected {
                    true => GapReason::Disconnected,
                    false => GapReason::Reconnected,
                };
                assert_eq!(reason, expected);
                connected = !connected;
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(connected);
}

/// Loading many books must leave room for other queries.
#[tokio::test]
async fn paces_snapshots() {
    let symbols: Vec<String> = (0..200).map(|index| format!("S{index}USDT")).collect();
    let listed: Vec<_> = symbols
        .iter()
        .map(|symbol| {
            format!(
                r#"{{"symbol":"{symbol}","contractType":"PERPETUAL","status":"TRADING",
                "baseAsset":"S","quoteAsset":"USDT","marginAsset":"USDT","filters":[]}}"#
            )
        })
        .collect();
    let info = format!(r#"{{"rateLimits":[],"symbols":[{}]}}"#, listed.join(","));
    let server = MockServer::start(move |request| match request.path.as_str() {
        "/fapi/v1/exchangeInfo" => Reply::new(200, info.clone()),
        _ => Reply::new(200, AT_100.1),
    })
    .await;
    let ids: Vec<_> = symbols
        .iter()
        .map(|symbol| InstrumentId::new(Environment::Testnet.venue_id(), symbol.as_str()))
        .collect();
    let _events = client(&server).market_events(&ids, BOOK).await.unwrap();
    tokio::time::sleep(Duration::from_millis(700)).await;
    // Three quarters of the weight of one minute.
    assert_eq!(server.requests_to("GET", "/fapi/v1/depth").len(), 90);
}

#[tokio::test]
async fn refuses_instruments_that_do_not_trade() {
    let server = fixed(
        200,
        r#"{"rateLimits":[],"symbols":[{"symbol":"BTCUSDT","contractType":"PERPETUAL",
        "status":"SETTLING","baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
        "filters":[]}]}"#,
    )
    .await;
    let result = client(&server).market_events(&[btc()], TRADES).await;
    assert_eq!(result.err().unwrap().kind, ErrorKind::Unavailable);
}
