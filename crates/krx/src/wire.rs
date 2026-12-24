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

/// An unrecognizable broker response. Never quote account fields in an error.
pub fn invalid() -> Error {
    Error::new(ErrorKind::Decode, "invalid broker response")
}

/// Exact representation for a number sent as a JSON string or number.
pub fn scalar(v: &serde_json::Value) -> Result<String, Error> {
    match v {
        serde_json::Value::String(s) if !s.trim().is_empty() => Ok(s.trim().to_string()),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        _ => Err(invalid()),
    }
}

/// Parses a price, quantity or duration without converting it to floating point.
pub fn number<T: std::str::FromStr>(v: &serde_json::Value) -> Result<T, Error> {
    scalar(v)?.parse().map_err(|_| invalid())
}

/// Decodes a record array.
pub fn rows(v: &serde_json::Value) -> Result<&[serde_json::Value], Error> {
    v.as_array().map(Vec::as_slice).ok_or_else(invalid)
}

/// Reads a numbered side of a KRX book. Zeroes are unused levels.
pub fn levels(
    v: &serde_json::Value,
    price: &str,
    qty: &str,
    count: usize,
) -> Result<Vec<cex_core::Level>, Error> {
    use cex_core::{Level, Price, Qty};
    let mut result = Vec::new();
    for i in 1..=count {
        let p = number(&v[format!("{price}{i}")])?;
        let q = number(&v[format!("{qty}{i}")])?;
        if p > Price::ZERO && q > Qty::ZERO {
            result.push(Level { price: p, qty: q });
        }
    }
    Ok(result)
}

/// Normalizes a broker's KST `YYYYMMDD` and `HHMMSS[fff]` fields.
pub fn timestamp(
    date: &serde_json::Value,
    time: &serde_json::Value,
) -> Result<cex_core::Timestamp, Error> {
    let date = crate::Date::parse(&scalar(date)?).ok_or_else(invalid)?;
    let time = scalar(time)?;
    let (hms, frac) = time.split_at_checked(6).ok_or_else(invalid)?;
    if !frac.bytes().all(|c| c.is_ascii_digit()) {
        return Err(invalid());
    }
    let mut ts = date.time(hms).ok_or_else(invalid)?;
    let ms = format!("{frac}000");
    ts.0 += ms[..3].parse::<i64>().map_err(|_| invalid())?;
    Ok(ts)
}

/// Duration of a supported intraday chart interval.
pub fn minutes(interval: cex_core::Interval) -> Result<u32, Error> {
    use cex_core::Interval::*;
    Ok(match interval {
        M1 => 1,
        M3 => 3,
        M5 => 5,
        M15 => 15,
        M30 => 30,
        H1 => 60,
        _ => return Err(Error::unsupported("unsupported intraday interval")),
    })
}

/// Filters exclusive cutoffs and keeps the latest bars in ascending order.
pub fn latest(
    mut bars: Vec<cex_core::Candle>,
    request: cex_core::CandleRequest,
) -> Vec<cex_core::Candle> {
    bars.retain(|bar| request.before.is_none_or(|b| bar.start < b));
    bars.sort_by_key(|bar| bar.start);
    bars.drain(..bars.len().saturating_sub(request.limit));
    bars
}
