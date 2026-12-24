//! Requests and responses.

use cex_core::{Error, ErrorKind};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;

/// More pages than any account needs, in case the venue repeats itself.
pub const MAX_PAGES: usize = 200;

/// Reads a successful response.
///
/// # Errors
///
/// Fails without quoting the response, which can contain account data.
pub fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(body).map_err(|error| {
        let (line, column) = (error.line(), error.column());
        let message = format!("unexpected response at line {line}, column {column}");
        Error::new(ErrorKind::Decode, message)
    })
}

/// Returns the error for a result that goes on after [`MAX_PAGES`]. A partial
/// result could be mistaken for a complete one.
pub fn too_many_pages() -> Error {
    Error::new(ErrorKind::Decode, "the result does not end")
}

/// Checks the number of wanted results.
///
/// # Errors
///
/// Fails when it is zero.
pub fn require_positive(limit: usize) -> Result<(), Error> {
    if limit > 0 {
        return Ok(());
    }
    let message = "the limit must be positive";
    Err(Error::new(ErrorKind::Validation, message))
}

/// Formats without trailing zeros, which a broker might not accept.
pub fn plain(value: Decimal) -> String {
    value.normalize().to_string()
}

/// Pads an order number, because the brokers do not promise leading zeros
/// everywhere. Returns `None` for the blank or zero they use for "none".
pub fn order_number(text: &str, digits: usize) -> Option<String> {
    let number = text.trim().trim_start_matches('0');
    (!number.is_empty()).then(|| format!("{number:0>digits$}"))
}

/// Reads a price or quantity from a real-time message. Sums of values without
/// a limit could overflow.
pub fn positive(text: &str) -> Option<Decimal> {
    let value: Decimal = text.parse().ok()?;
    (value > Decimal::ZERO && value < Decimal::from(1_000_000_000_000_i64)).then_some(value)
}
