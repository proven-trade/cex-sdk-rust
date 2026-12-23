//! Meaning of error responses.

use cex_core::{Error, ErrorKind};
use cex_runtime::Response;
use serde::Deserialize;
use serde::de::DeserializeOwned;

#[derive(Deserialize)]
struct Body {
    code: i64,
    msg: String,
}

/// Reads a successful response.
pub(crate) fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(body).map_err(|error| {
        // The error text itself can quote account data.
        let (line, column) = (error.line(), error.column());
        let message = format!("unexpected response at line {line}, column {column}");
        Error::new(ErrorKind::Decode, message)
    })
}

/// Classifies a response with an error status.
pub(crate) fn from_response(response: &Response) -> Error {
    let status = response.status;
    let body = serde_json::from_slice::<Body>(&response.body).ok();
    let kind = classify(status, body.as_ref().map(|body| body.code));
    let mut error = match body {
        Some(body) => Error::new(kind, body.msg).with_venue_code(body.code.to_string()),
        None => Error::new(kind, format!("HTTP {status}")),
    };
    error.retry_after = response
        .header("retry-after")
        .and_then(|value| value.trim().parse().ok())
        .map(std::time::Duration::from_secs);
    error
}

fn classify(status: u16, code: Option<i64>) -> ErrorKind {
    match (status, code) {
        (418 | 429, _) | (_, Some(-1003 | -1015)) => ErrorKind::RateLimited,
        (_, Some(-1002 | -1022 | -2014 | -2015)) => ErrorKind::Authentication,
        (_, Some(-2011 | -2013)) => ErrorKind::NotFound,
        (_, Some(-2018 | -2019)) => ErrorKind::InsufficientBalance,
        (_, Some(-1007)) | (408, _) => ErrorKind::Timeout,
        (500.., _) | (_, Some(-1008)) => ErrorKind::Unavailable,
        (401, None) => ErrorKind::Authentication,
        (403, None) => ErrorKind::Permission,
        (_, Some(-4999..=-4000 | -1199..=-1100)) => ErrorKind::Validation,
        _ => ErrorKind::Venue,
    }
}
