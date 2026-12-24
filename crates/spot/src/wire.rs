//! Lossless JSON conversion and common market data layouts.

use cex_core::*;
use chrono::{DateTime, SecondsFormat, Utc};
use rust_decimal::Decimal;
use serde_json::Value;
use std::str::FromStr;

/// Response shape or numeric range mismatch.
pub fn invalid() -> Error {
    Error::new(ErrorKind::Decode, "invalid spot market response")
}
/// Market code returned by a symbol-specific endpoint must match.
pub fn matches_symbol(v: &Value, id: &InstrumentId) -> Result<(), Error> {
    if v.as_str() != Some(id.code.as_str()) {
        return Err(invalid());
    }
    Ok(())
}
/// Nonempty text.
pub fn text(v: &Value) -> Result<&str, Error> {
    v.as_str().filter(|s| !s.is_empty()).ok_or_else(invalid)
}
/// JSON array, including an empty result.
pub fn rows(v: &Value) -> Result<&[Value], Error> {
    v.as_array().map(Vec::as_slice).ok_or_else(invalid)
}
/// JSON string or exact JSON number. Requires serde_json arbitrary_precision.
pub fn scalar(v: &Value) -> Result<String, Error> {
    match v {
        Value::Number(n) => Ok(n.to_string()),
        _ => Ok(text(v)?.into()),
    }
}
/// Parse either representation, without going through an f64.
pub fn num<T: FromStr>(v: &Value) -> Result<T, Error> {
    scalar(v)?.parse().map_err(|_| invalid())
}
/// Precision in decimal places converted into a step.
pub fn unit(v: &Value) -> Result<Decimal, Error> {
    Decimal::try_from_i128_with_scale(1, num(v)?).map_err(|_| invalid())
}
/// Applies constant tick and lot sizes.
pub fn rules(mut p: SpotInstrument, tick: Price, step: Qty) -> Result<SpotInstrument, Error> {
    if step <= Qty::ZERO {
        return Err(invalid());
    }
    p.ticks = Some(TickTable::new(vec![(Price::ZERO, tick)]).ok_or_else(invalid)?);
    p.step = Some(step);
    Ok(p)
}
/// Millisecond timestamp.
pub fn ms(v: &Value) -> Result<Timestamp, Error> {
    num(v).map(Timestamp)
}
/// Seconds, allowing an exact fractional part. Discard sub-millisecond digits.
pub fn seconds(v: &Value) -> Result<Timestamp, Error> {
    let value: Price = num(v)?;
    let n = value
        .get()
        .checked_mul(Decimal::from(1000))
        .ok_or_else(invalid)?;
    Ok(Timestamp(n.trunc().try_into().map_err(|_| invalid())?))
}
/// ISO-8601 UTC timestamp.
pub fn iso(v: &Value) -> Result<Timestamp, Error> {
    let raw = text(v)?;
    let s = if raw.len() == 19 {
        format!("{raw}Z")
    } else {
        raw.into()
    };
    DateTime::parse_from_rfc3339(&s)
        .map(|dt| Timestamp(dt.timestamp_millis()))
        .map_err(|_| invalid())
}
/// UTC query timestamp.
pub fn utc(t: Timestamp) -> Result<String, Error> {
    DateTime::<Utc>::from_timestamp_millis(t.0)
        .map(|v| v.to_rfc3339_opts(SecondsFormat::Millis, true))
        .ok_or_else(|| {
            Error::new(
                ErrorKind::Validation,
                "candle cutoff outside supported range",
            )
        })
}
/// A buy or sell aggressor.
pub fn side(v: &Value) -> Option<Side> {
    match v.as_str()? {
        "buy" | "Buy" | "BUY" | "BID" | "b" => Some(Side::Buy),
        "sell" | "Sell" | "SELL" | "ASK" | "s" => Some(Side::Sell),
        _ => None,
    }
}
/// Converts a boolean buyer-aggressor flag.
pub fn buyer_taker(v: &Value) -> Option<Side> {
    v.as_bool().map(|b| if b { Side::Buy } else { Side::Sell })
}
/// Last price.
pub fn last(id: &InstrumentId, price: &Value, time: Option<Timestamp>) -> Result<Ticker, Error> {
    Ok(Ticker {
        instrument: id.clone(),
        last: num(price)?,
        time,
    })
}
/// Order book with `[price, size, ...]` rows or objects.
pub fn book(
    id: &InstrumentId,
    bids: &Value,
    asks: &Value,
    time: Option<Timestamp>,
    fields: Option<(&str, &str)>,
) -> Result<OrderBook, Error> {
    let levels = |v| {
        rows(v)?
            .iter()
            .map(|l| {
                let (price, qty) = match fields {
                    Some((p, q)) => (&l[p], &l[q]),
                    None => (&l[0], &l[1]),
                };
                Ok(Level {
                    price: num(price)?,
                    qty: num(qty)?,
                })
            })
            .collect::<Result<Vec<_>, Error>>()
    };
    Ok(OrderBook {
        instrument: id.clone(),
        bids: levels(bids)?,
        asks: levels(asks)?,
        time,
    })
}
/// Public execution.
pub fn trade(
    id: &InstrumentId,
    key: &Value,
    price: &Value,
    qty: &Value,
    time: Timestamp,
    taker: Option<Side>,
) -> Result<Trade, Error> {
    Ok(Trade {
        instrument: id.clone(),
        id: if key.is_null() {
            None
        } else {
            Some(scalar(key)?)
        },
        price: num(price)?,
        qty: num(qty)?,
        time,
        taker,
    })
}
/// Candle from venue-specific field order.
pub fn bar(start: Timestamp, [o, h, l, c, v]: [&Value; 5]) -> Result<Candle, Error> {
    Ok(Candle {
        start,
        open: num(o)?,
        high: num(h)?,
        low: num(l)?,
        close: num(c)?,
        volume: num(v)?,
    })
}
/// Common `[milliseconds, open, high, low, close, volume]` format.
pub fn kline(a: &Value) -> Result<Candle, Error> {
    bar(ms(&a[0])?, [&a[1], &a[2], &a[3], &a[4], &a[5]])
}
/// Candle duration in minutes.
pub fn minutes(i: Interval) -> Result<i64, Error> {
    use Interval::*;
    Ok(match i {
        M1 => 1,
        M3 => 3,
        M5 => 5,
        M15 => 15,
        M30 => 30,
        H1 => 60,
        H4 => 240,
        D1 => 1440,
        W1 => 10080,
        _ => return Err(unsupported()),
    })
}
/// Intervals spelled as 1m, 1h, 1d, 1w.
pub fn interval(i: Interval) -> Result<&'static str, Error> {
    use Interval::*;
    Ok(match i {
        M1 => "1m",
        M3 => "3m",
        M5 => "5m",
        M15 => "15m",
        M30 => "30m",
        H1 => "1h",
        H4 => "4h",
        D1 => "1d",
        W1 => "1w",
        _ => return Err(unsupported()),
    })
}
/// Unsupported candle options.
pub fn unsupported() -> Error {
    Error::unsupported("unsupported candle interval or historical cutoff")
}
/// Appends an optional inclusive upper bound in milliseconds.
pub async fn timed(
    t: &crate::Transport,
    path: &str,
    params: &[(&str, &str)],
    key: &str,
    before: Option<Timestamp>,
) -> Result<Value, Error> {
    let mut params = params.to_vec();
    let end = before.map(|b| (b.0 - 1).to_string());
    if let Some(end) = &end {
        params.push((key, end))
    }
    t.get(path, &params).await
}

/// An exclusive cutoff in Korean local time, rounded up to a whole second.
pub fn kst(t: Timestamp) -> Result<String, Error> {
    let millis = t.0.saturating_add(9 * 3600 * 1000 + 999);
    DateTime::<Utc>::from_timestamp_millis(millis)
        .map(|v| v.format("%Y-%m-%dT%H:%M:%S").to_string())
        .ok_or_else(|| {
            Error::new(
                ErrorKind::Validation,
                "candle cutoff outside supported range",
            )
        })
}

/// A latest-only endpoint can serve a cutoff inside its rolling history.
/// Older ranges are unsupported, not evidence that nothing traded.
pub fn recent_window(bars: Vec<Candle>, before: Option<Timestamp>) -> Result<Vec<Candle>, Error> {
    if let Some(cutoff) = before
        && !bars.iter().any(|bar| bar.start < cutoff)
    {
        return Err(Error::unsupported(
            "cutoff outside the venue's recent candle history",
        ));
    }
    Ok(bars)
}
