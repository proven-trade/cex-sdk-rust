//! Common /api/v3 market data format.
use crate::{Transport, wire::*};
use cex_core::*;
/// Single symbol price.
pub async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
    let v = t
        .get("/api/v3/ticker/price", &[("symbol", &id.code)])
        .await?;
    matches_symbol(&v["symbol"], id)?;
    last(id, &v["price"], None)
}
/// Limited depth snapshot.
pub async fn snapshot(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
    let v = t
        .get(
            "/api/v3/depth",
            &[("symbol", &id.code), ("limit", &depth.min(100).to_string())],
        )
        .await?;
    book(id, &v["bids"], &v["asks"], None, None)
}
/// Executions tagged by whether the buyer made the market.
pub async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
    let v = t
        .get(
            "/api/v3/trades",
            &[("symbol", &id.code), ("limit", &limit.min(500).to_string())],
        )
        .await?;
    rows(&v)?
        .iter()
        .map(|a| {
            let taker = a["isBuyerMaker"]
                .as_bool()
                .map(|maker| if maker { Side::Sell } else { Side::Buy });
            trade(id, &a["id"], &a["price"], &a["qty"], ms(&a["time"])?, taker)
        })
        .collect()
}
/// Price bars.
pub async fn candles(
    t: &Transport,
    id: &InstrumentId,
    r: CandleRequest,
    unit: &str,
) -> Result<Vec<Candle>, Error> {
    let v = timed(
        t,
        "/api/v3/klines",
        &[
            ("symbol", &id.code),
            ("interval", unit),
            ("limit", &r.limit.min(500).to_string()),
        ],
        "endTime",
        r.before,
    )
    .await?;
    rows(&v)?.iter().map(kline).collect()
}

mod fills;
mod orders;
mod signed;

/// Marker for API v3 trading clients.
pub enum Signed {}

/// The two venues differ in order types, headers, identifiers and errors.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// Binance global spot API.
    Binance,
    /// MEXC spot API.
    Mexc,
}

/// An exchange supporting HMAC-authenticated API v3 operations.
pub trait Trading: crate::Exchange {
    /// Wire protocol used by the signed endpoints.
    const API: Protocol;
}

/// Parses an optional nonnegative filter. A zero boundary disables that filter.
pub fn boundary<T: std::str::FromStr + PartialOrd + Default>(
    v: &serde_json::Value,
) -> Result<Option<T>, Error> {
    if v.is_null() {
        return Ok(None);
    }
    let n = num::<T>(v)?;
    if n < T::default() {
        return Err(invalid());
    }
    Ok((n > T::default()).then_some(n))
}
