//! Meaning of responses.

use cex_core::{Error, ErrorKind};
use cex_runtime::{Failure, Response};
use serde::Deserialize;
use serde::de::DeserializeOwned;

/// The part that all responses share. Authentication has its own format.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Body {
    rt_cd: Option<String>,
    msg_cd: Option<String>,
    msg1: Option<String>,
    error_code: Option<String>,
    error_description: Option<String>,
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

/// Fails unless the venue reports success. Its HTTP status is not enough.
pub(crate) fn check(response: &Response) -> Result<(), Error> {
    let ok = (200..300).contains(&response.status);
    let body: Body = serde_json::from_slice(&response.body).unwrap_or_default();
    if ok && body.rt_cd.as_deref() == Some("0") {
        return Ok(());
    }
    Err(refusal(response.status, body))
}

/// Like [`check`], for requests that change something. Decides whether an
/// error proves that nothing happened.
pub(crate) fn check_change(response: &Response) -> Result<(), Failure> {
    let Err(error) = check(response) else {
        return Ok(());
    };
    let definite = match error.venue_code.as_deref() {
        // Without the venue's own format, something in between has answered.
        None => false,
        // Success and an error at once.
        Some(_) if claims_success(response) => false,
        // The gateway either refused the request itself or lost contact with
        // the system behind it. Only the former proves anything.
        Some(code) if code.starts_with("EGW") => matches!(
            error.kind,
            ErrorKind::RateLimited | ErrorKind::Authentication | ErrorKind::Permission
        ),
        // Errors between its systems, except for complaints about the input.
        Some(code) if code.starts_with("OPSQ") => {
            // OPSQ2003 is about passing the request on, not about its content.
            (code.starts_with("OPSQ2") && code != "OPSQ2003") || code.starts_with("OPSQ999")
        }
        Some(_) => true,
    };
    Err(match definite {
        true => Failure::Rejected(error),
        false => Failure::Unknown(error),
    })
}

fn claims_success(response: &Response) -> bool {
    let body: Body = serde_json::from_slice(&response.body).unwrap_or_default();
    body.rt_cd.as_deref() == Some("0")
}

/// Classifies a response that is known to be an error.
pub(crate) fn from_response(response: &Response) -> Error {
    let body = serde_json::from_slice(&response.body).unwrap_or_default();
    refusal(response.status, body)
}

fn refusal(status: u16, body: Body) -> Error {
    let codes = [body.msg_cd, body.error_code].into_iter().flatten();
    let mut codes = codes.map(|code| code.trim().to_owned());
    // A blank code says as little as none.
    let code = codes.find(|code| !code.is_empty());
    let kind = classify(status, code.as_deref());
    let message = body.msg1.or(body.error_description);
    let message = message.map(|message| message.trim().to_owned());
    let error = Error::new(kind, message.unwrap_or_else(|| format!("HTTP {status}")));
    match code {
        Some(code) => error.with_venue_code(code),
        None => error,
    }
}

/// Whether the venue refused the token rather than the request.
pub(crate) fn concerns_token(error: &Error) -> bool {
    matches!(
        error.venue_code.as_deref(),
        Some("EGW00121" | "EGW00122" | "EGW00123")
    )
}

fn classify(status: u16, code: Option<&str>) -> ErrorKind {
    match (status, code) {
        (_, Some("EGW00133" | "EGW00201" | "EGW00215")) | (429, _) => ErrorKind::RateLimited,
        (_, Some("EGW00301" | "EGW00302")) | (408, None) => ErrorKind::Timeout,
        (_, Some("EGW00001" | "EGW00002" | "EGW00202" | "EGW00203" | "EGW00300")) => {
            ErrorKind::Unavailable
        }
        (_, Some("EGW00003" | "EGW00004" | "EGW00206" | "EGW00207")) => ErrorKind::Permission,
        (_, Some("EGW00102" | "EGW00103" | "EGW00104" | "EGW00105" | "EGW00304")) => {
            ErrorKind::Authentication
        }
        (_, Some("EGW00121" | "EGW00122" | "EGW00123")) => ErrorKind::Authentication,
        (_, Some(_)) => ErrorKind::Venue,
        (401, None) => ErrorKind::Authentication,
        (403, None) => ErrorKind::Permission,
        (500.., None) => ErrorKind::Unavailable,
        // A success status without the usual body.
        (200..300, None) => ErrorKind::Decode,
        _ => ErrorKind::Venue,
    }
}
