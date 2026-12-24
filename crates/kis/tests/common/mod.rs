//! Client setup shared by the tests.
#![allow(dead_code, reason = "not every test file uses everything")]

pub mod broker;

use std::io::{Cursor, Write};

use cex_core::InstrumentId;
use cex_kis::{Account, Config, Credentials, Environment, Kis};
use cex_testkit::mock::{MockRequest, MockServer, Reply};

pub const PRICE: &str = "/uapi/domestic-stock/v1/quotations/inquire-price";

/// Settings for the mock server.
pub fn config(server: &MockServer, environment: Environment) -> Config {
    let mut config = Config::new(environment, Credentials::new("app-key", "app-secret"));
    config.endpoints.rest = server.url();
    config.endpoints.master = server.url();
    config.requests_per_second = 1000;
    config.account = Some(Account::new("12345678", "01").unwrap());
    config
}

pub fn client(server: &MockServer) -> Kis {
    Kis::new(config(server, Environment::Live)).unwrap()
}

pub fn samsung() -> InstrumentId {
    InstrumentId::new(Environment::Live.venue_id(), "005930")
}

/// Starts a server that issues tokens and lists instruments by itself.
pub async fn venue(handler: impl Fn(&MockRequest) -> Reply + Send + Sync + 'static) -> MockServer {
    MockServer::start(move |request| match request.path.as_str() {
        "/oauth2/tokenP" => Reply::new(200, r#"{"access_token":"token","expires_in":86400}"#),
        _ => handler(request),
    })
    .await
}

/// Answers successfully with these fields.
pub fn ok(fields: &str) -> Reply {
    Reply::new(
        200,
        format!(r#"{{"rt_cd":"0","msg_cd":"OK","msg1":"",{fields}}}"#),
    )
}

/// One line of a master file. `tail` is where the fields after the name differ
/// between the markets.
pub fn listing(code: &str, name: &str, group: &str, length: usize, unit: usize) -> Vec<u8> {
    let mut line = vec![b' '; length];
    line[..code.len()].copy_from_slice(code.as_bytes());
    let (name, _, _) = encoding_rs::EUC_KR.encode(name);
    line[21..21 + name.len()].copy_from_slice(&name);
    line[61..63].copy_from_slice(group.as_bytes());
    line[unit..unit + 5].copy_from_slice(b"00001");
    line[unit + 10] = b'N';
    line
}

pub fn zipped(lines: &[Vec<u8>]) -> Vec<u8> {
    let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    archive.start_file("code.mst", options).unwrap();
    for line in lines {
        archive.write_all(line).unwrap();
        archive.write_all(b"\n").unwrap();
    }
    archive.finish().unwrap().into_inner()
}
