//! Venue-neutral trading types and capability traits.
//!
//! This crate has no network dependency. Adapters for exchanges and brokers
//! implement the capability traits they support, so calling an unsupported
//! capability is a compile error rather than a runtime surprise.

mod account;
mod error;
mod event;
mod id;
mod instrument;
mod market;
mod num;
mod order;
mod outcome;
mod spot;
mod venue;

pub use account::{Balance, Position};
pub use error::{Error, ErrorKind, ValidationError};
pub use event::{EventStream, GapReason, MarketEvent, OrderEvent};
pub use id::{ClientOrderId, InstrumentId, OrderId, VenueId};
pub use instrument::{
    EquityInstrument, EquityKind, Instrument, PerpInstrument, PriceLimits, TickTable, Timestamp,
};
pub use market::{Candle, CandleRequest, Interval, Level, OrderBook, Ticker, Trade};
pub use num::{Money, ParseNumberError, Price, Qty, Rounding, is_multiple, quantize};
pub use order::{
    Amendment, Fill, Order, OrderKind, OrderRef, OrderRequest, OrderStatus, PositionEffect, Side,
    TimeInForce,
};
pub use outcome::{
    CancelAccepted, Lookup, MatchBasis, OrderAck, OrderTicket, PreparedOrder, Rejection,
    SubmitOutcome, TicketAction,
};
pub use spot::{SpotInstrument, SpotLimits};
pub use venue::{
    AccountRead, InstrumentCatalog, MarginMode, MarketChannel, MarketData, MarketStream,
    OrderAmend, OrderEntry, OrderEvents, OrderQuery, PerpSettings, PositionRead, SessionState,
    TradingSessions, Venue,
};
