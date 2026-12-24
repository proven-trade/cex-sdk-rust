//! Real-time events.

use std::pin::Pin;

use futures_core::Stream;

use crate::{Error, Fill, InstrumentId, Order, OrderBook, Trade};

/// Boxed event stream.
///
/// Reconnecting is the adapter's job and shows up as a gap event. An `Err`
/// item is final: the stream ends after it.
pub type EventStream<T> = Pin<Box<dyn Stream<Item = Result<T, Error>> + Send>>;

/// Why events may be missing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum GapReason {
    /// A connection was lost. Some or all events are missing until
    /// [`GapReason::Reconnected`].
    Disconnected,
    /// The subscription is active again. Query now what happened in between.
    Reconnected,
    /// The consumer was too slow and events were discarded, including other
    /// gaps. The connection is up unless [`GapReason::Disconnected`] follows.
    Lagged,
    /// A sequence number was skipped.
    Sequence,
    /// A message arrived that could not be read.
    Undecodable,
    /// The venue announced a change whose details could not be fetched.
    Unresolved,
}

/// Public market event.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MarketEvent {
    /// Current order book. Intermediate books may be merged.
    Book(OrderBook),
    /// Public trade.
    Trade(Trade),
    /// Events may be missing before this point.
    Gap {
        /// Why.
        reason: GapReason,
        /// Affected instrument. `None` means every subscribed one.
        instrument: Option<InstrumentId>,
    },
}

/// Event about the caller's own orders.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OrderEvent {
    /// An order was created or changed.
    Update(Order),
    /// An order traded.
    Fill(Fill),
    /// Events may be missing before this point. Query orders to catch up.
    Gap(GapReason),
}
