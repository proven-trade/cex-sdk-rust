//! Client setup shared by the tests.
#![allow(dead_code, reason = "not every test file uses everything")]

pub mod broker;

use cex_core::{EquityInstrument, EquityKind, Error, InstrumentId, TickTable, Timestamp};
use cex_kiwoom::{Config, Credentials, Environment, Kiwoom, MemoryStore, Token, TokenStore};
use cex_krx::{Date, time_of_day};
use cex_testkit::mock::{MockRequest, MockServer, Reply};
use serde_json::Value;

pub const TOKEN: &str = "/oauth2/token";

/// Settings for the mock server.
pub fn config(server: &MockServer, environment: Environment) -> Config {
    let mut config = Config::new(environment, Credentials::new("app-key", "app-secret"));
    config.endpoints.rest = server.url();
    config.endpoints.stream = server.url().replace("http:", "ws:");
    config.requests_per_second = Some(1000);
    config
}

pub fn client(server: &MockServer) -> Kiwoom {
    Kiwoom::new(config(server, Environment::Live)).unwrap()
}

pub fn samsung() -> InstrumentId {
    InstrumentId::new(Environment::Live.venue_id(), "005930")
}

pub fn instrument() -> EquityInstrument {
    let price = |text: &str| text.parse().unwrap();
    EquityInstrument {
        id: samsung(),
        name: "삼성전자".into(),
        market: "KOSPI".into(),
        kind: EquityKind::Stock,
        ticks: TickTable::new(vec![(price("0"), price("100"))]).unwrap(),
        lot: "1".parse().unwrap(),
        price_limits: None,
        halted: false,
        updated_at: Timestamp(0),
    }
}

pub fn token(name: &str) -> Reply {
    Reply::new(
        200,
        format!(
            r#"{{"expires_dt":"20990101000000","token_type":"bearer","token":"{name}",
            "return_code":0,"return_msg":"정상적으로 처리되었습니다"}}"#
        ),
    )
}

/// Starts a server that issues tokens by itself. The handler gets the function
/// and the body of a request.
pub async fn venue(
    handler: impl Fn(&str, &Value, &MockRequest) -> Reply + Send + Sync + 'static,
) -> MockServer {
    MockServer::start(move |request| {
        assert_eq!(request.method, "POST");
        if request.path == TOKEN {
            return token("token");
        }
        let body = serde_json::from_str(&request.body).unwrap();
        handler(request.header("api-id").unwrap(), &body, request)
    })
    .await
}

/// Answers successfully with these fields.
pub fn ok(fields: &str) -> Reply {
    Reply::new(
        200,
        format!(r#"{{{fields},"return_code":0,"return_msg":"정상적으로 처리되었습니다"}}"#),
    )
}

/// Bodies of the requests to a function.
pub fn sent(server: &MockServer, id: &str) -> Vec<Value> {
    let requests = server.requests().into_iter();
    requests
        .filter(|request| request.header("api-id") == Some(id))
        .map(|request| serde_json::from_str(&request.body).unwrap())
        .collect()
}

/// Date and time in Seoul as the venue writes them.
pub fn korean(time: Timestamp) -> (String, String) {
    (Date::of(time).to_string(), time_of_day(time))
}

/// A store that has the token `stored` under every name.
#[derive(Default)]
pub struct Prefilled(MemoryStore);

impl TokenStore for Prefilled {
    fn load(&self, name: &str) -> Result<Option<Token>, Error> {
        let stored = Token::new("stored", Timestamp(4_000_000_000_000));
        Ok(self.0.load(name)?.or(Some(stored)))
    }

    fn save(&self, name: &str, token: &Token) -> Result<(), Error> {
        self.0.save(name, token)
    }
}
