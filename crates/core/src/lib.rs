//! Venue-neutral trading types and capability traits.
//!
//! This crate has no network dependency. Adapters for exchanges and brokers
//! implement the capability traits they support, so calling an unsupported
//! capability is a compile error rather than a runtime surprise.

mod error;
mod id;
mod instrument;
mod num;
mod order;

pub use error::{Error, ErrorKind, ValidationError};
pub use id::{ClientOrderId, InstrumentId, OrderId, VenueId};
pub use instrument::{
    EquityInstrument, EquityKind, Instrument, PerpInstrument, PriceLimits, TickTable, Timestamp,
};
pub use num::{Money, ParseNumberError, Price, Qty, Rounding, is_multiple, quantize};
pub use order::{OrderKind, OrderRequest, PositionEffect, Side, TimeInForce};
