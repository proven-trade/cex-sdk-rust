//! Meaning of responses.

use cex_core::{Error, ErrorKind};
use cex_runtime::{Failure, Response};
use serde::Deserialize;
use serde_json::Value;

/// The part that all responses share.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Body {
    /// A number or a text with one.
    return_code: Option<Value>,
    return_msg: Option<String>,
}

/// Reads a code such as `0`, `"0"` or `"0000"`.
fn code_of(value: &Value) -> Option<u64> {
    match value {
        Value::String(text) => text.trim().parse().ok(),
        value => value.as_u64(),
    }
}

/// Finds the specific code in a message, `[1513:…]` or `CODE=8005`.
fn embedded_code(message: &str) -> Option<u64> {
    let digits = |text: &str| {
        let end = text
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(text.len());
        let code = text[..end].parse().ok().filter(|_| (3..=5).contains(&end));
        code.map(|code: u64| (code, end))
    };
    let mut brackets = message.split('[').skip(1);
    let bracketed = brackets.find_map(|text| {
        let (code, end) = digits(text)?;
        text[end..].starts_with(':').then_some(code)
    });
    let named = || Some(digits(message.split_once("CODE=")?.1)?.0);
    bracketed.or_else(named)
}

/// Describes a refusal, or returns `None` if the code means success. The
/// general code says little when the message has a specific one.
pub(crate) fn refusal(code: Option<&Value>, message: Option<&str>, status: u16) -> Option<Error> {
    let code = code.and_then(code_of);
    if code == Some(0) && (200..300).contains(&status) {
        return None;
    }
    let message = message.unwrap_or_default().trim();
    let code = code
        .filter(|code| *code != 0)
        .map(|code| embedded_code(message).unwrap_or(code));
    let error = Error::new(
        classify(status, code),
        match message {
            "" => format!("unexpected response with HTTP status {status}"),
            message => message.to_owned(),
        },
    );
    Some(match code {
        Some(code) => error.with_venue_code(code.to_string()),
        None => error,
    })
}

/// Fails unless the venue reports success. Its HTTP status is not enough.
pub(crate) fn check(response: &Response) -> Result<(), Error> {
    let body: Body = serde_json::from_slice(&response.body).unwrap_or_default();
    let (code, message) = (body.return_code, body.return_msg);
    refusal(code.as_ref(), message.as_deref(), response.status).map_or(Ok(()), Err)
}

/// Like [`check`], for requests that change something. Decides whether an
/// error proves that nothing happened.
///
/// Only the errors of the official list do, except for the "unexpected" one.
/// What a refusal by the exchange or the order system looks like is not
/// documented, so other codes leave the outcome open.
pub(crate) fn check_change(response: &Response) -> Result<(), Failure> {
    check(response).map_err(|error| {
        let code = error.venue_code.as_deref();
        let definite = match code.and_then(|code| code.parse().ok()) {
            Some(1501 | 1504 | 1505 | 1511..=1518 | 1687 | 1700..=1702 | 1901..=1904) => true,
            Some(8001..=8003 | 8005 | 8006 | 8009..=8012 | 8015 | 8016 | 8020) => true,
            Some(8030 | 8031 | 8040 | 8050 | 8103 | 8104 | 8200) => true,
            // The limit is checked before anything else.
            _ => error.kind == ErrorKind::RateLimited,
        };
        match definite {
            true => Failure::Rejected(error),
            false => Failure::Unknown(error),
        }
    })
}

/// Whether the venue refused the token rather than the request. The official
/// client requests another token for the same codes.
pub(crate) fn concerns_token(error: &Error) -> bool {
    matches!(error.venue_code.as_deref(), Some("8005" | "8031" | "8103"))
}

fn classify(status: u16, code: Option<u64>) -> ErrorKind {
    match (status, code) {
        (429, _) | (_, Some(1700..=1702)) => ErrorKind::RateLimited,
        (_, Some(1501..=1518 | 1687 | 8020)) => ErrorKind::Validation,
        (_, Some(1901..=1903)) => ErrorKind::NotFound,
        // Not at Nextrade, or not in paper trading.
        (_, Some(1904 | 8104)) => ErrorKind::Unsupported,
        (_, Some(1999)) => ErrorKind::Unavailable,
        // The address or device is not registered, or a corporate customer.
        (_, Some(8010 | 8040 | 8050 | 8200)) => ErrorKind::Permission,
        (_, Some(8001..=8049 | 8103)) => ErrorKind::Authentication,
        (_, Some(_)) => ErrorKind::Venue,
        (401, None) => ErrorKind::Authentication,
        (403, None) => ErrorKind::Permission,
        (408, None) => ErrorKind::Timeout,
        (500.., None) => ErrorKind::Unavailable,
        // A success status without the usual body.
        (200..300, None) => ErrorKind::Decode,
        _ => ErrorKind::Venue,
    }
}
