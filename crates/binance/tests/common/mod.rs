//! Client setup shared by the tests.
#![allow(dead_code, reason = "not every test file uses everything")]

use std::time::Duration;

use cex_binance::{Config, Credentials, Endpoints, Environment, Usdm};
use cex_core::{InstrumentId, PerpInstrument, Timestamp};
use cex_testkit::mock::{MockServer, Reply};

pub const TIME: &str = r#"{"serverTime":1700000000000}"#;

/// Creates a client for the mock server, with test credentials.
pub fn client(server: &MockServer) -> Usdm {
    client_at(&server.url())
}

pub fn client_at(url: &str) -> Usdm {
    client_within(url, Duration::from_secs(10))
}

/// Creates a client with a time limit per call.
pub fn client_within(url: &str, timeout: Duration) -> Usdm {
    let ws = url.replacen("http", "ws", 1);
    let mut config = Config::new(Environment::Testnet);
    config.endpoints = Endpoints {
        rest: url.into(),
        public_ws: format!("{ws}/public/stream"),
        market_ws: format!("{ws}/market/stream"),
        private_ws: format!("{ws}/private/ws"),
    };
    config.credentials = Some(Credentials::new("main", "test-key", "test-secret"));
    config.timeout = timeout;
    Usdm::new(config).unwrap()
}

pub fn btc() -> InstrumentId {
    InstrumentId::new(Environment::Testnet.venue_id(), "BTCUSDT")
}

/// Answers every path with the same body, except the server time.
pub async fn fixed(status: u16, body: &'static str) -> MockServer {
    MockServer::start(move |request| match request.path.as_str() {
        "/fapi/v1/time" => Reply::new(200, TIME),
        _ => Reply::new(status, body),
    })
    .await
}

pub fn instrument() -> PerpInstrument {
    PerpInstrument {
        id: btc(),
        base: "BTC".into(),
        quote: "USDT".into(),
        settle: "USDT".into(),
        tick: "0.10".parse().unwrap(),
        step: "0.001".parse().unwrap(),
        min_qty: "0.001".parse().unwrap(),
        min_notional: Some("50".parse().unwrap()),
        updated_at: Timestamp(0),
    }
}
