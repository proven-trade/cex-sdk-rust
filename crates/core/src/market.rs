//! Public market data.

use crate::{InstrumentId, Price, Qty, Side, Timestamp};

/// One price level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Level {
    /// Price of the level.
    pub price: Price,
    /// Total quantity at that price.
    pub qty: Qty,
}

/// Order book. Both sides start at the best price.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderBook {
    /// Instrument.
    pub instrument: InstrumentId,
    /// Bids, highest first.
    pub bids: Vec<Level>,
    /// Asks, lowest first.
    pub asks: Vec<Level>,
    /// Venue time, if published.
    pub time: Option<Timestamp>,
}

/// Latest traded price.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ticker {
    /// Instrument.
    pub instrument: InstrumentId,
    /// Last traded price.
    pub last: Price,
    /// Venue time, if published.
    pub time: Option<Timestamp>,
}

/// Public trade.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trade {
    /// Instrument.
    pub instrument: InstrumentId,
    /// Venue trade identifier, if published.
    pub id: Option<String>,
    /// Trade price.
    pub price: Price,
    /// Traded quantity.
    pub qty: Qty,
    /// Side of the order that took liquidity, if published.
    pub taker: Option<Side>,
    /// Trade time.
    pub time: Timestamp,
}

/// Candle length.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
#[allow(missing_docs, reason = "the names are self-explanatory")]
pub enum Interval {
    M1,
    M3,
    M5,
    M15,
    M30,
    H1,
    H4,
    D1,
    W1,
}

/// Price candle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Candle {
    /// Start of the interval.
    pub start: Timestamp,
    /// First price.
    pub open: Price,
    /// Highest price.
    pub high: Price,
    /// Lowest price.
    pub low: Price,
    /// Last price.
    pub close: Price,
    /// Traded quantity.
    pub volume: Qty,
}

/// Candle query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CandleRequest {
    /// Candle length.
    pub interval: Interval,
    /// Return candles starting before this time. `None` means the latest.
    pub before: Option<Timestamp>,
    /// Maximum number of candles.
    pub limit: usize,
}
