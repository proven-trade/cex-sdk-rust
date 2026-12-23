//! Capability traits.
//!
//! An adapter implements the traits its venue supports and no others.

use std::future::Future;

use crate::{
    Amendment, Balance, CancelAccepted, Candle, CandleRequest, Error, EventStream, Fill,
    Instrument, InstrumentId, Lookup, MarketEvent, Money, Order, OrderAck, OrderBook, OrderEvent,
    OrderRef, OrderRequest, OrderTicket, Position, PreparedOrder, SubmitOutcome, Ticker, Timestamp,
    Trade, VenueId,
};

/// An exchange or broker.
pub trait Venue: Send + Sync {
    /// Product type, which decides the order rules.
    type Instrument: Instrument;
    /// Order options only this venue understands.
    type OrderOptions: Default + Send + Sync;

    /// Returns the venue identifier.
    fn id(&self) -> VenueId;
}

/// Lists products and their order rules.
pub trait InstrumentCatalog: Venue {
    /// Fetches every supported product.
    fn instruments(&self) -> impl Future<Output = Result<Vec<Self::Instrument>, Error>> + Send;

    /// Fetches one product with current rules.
    fn instrument(
        &self,
        code: &str,
    ) -> impl Future<Output = Result<Self::Instrument, Error>> + Send;
}

/// Queries public market data.
pub trait MarketData: Venue {
    /// Fetches the last price.
    fn ticker(&self, id: &InstrumentId) -> impl Future<Output = Result<Ticker, Error>> + Send;

    /// Fetches the order book with at most `depth` levels per side.
    fn order_book(
        &self,
        id: &InstrumentId,
        depth: usize,
    ) -> impl Future<Output = Result<OrderBook, Error>> + Send;

    /// Fetches recent trades, newest first.
    fn recent_trades(
        &self,
        id: &InstrumentId,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Trade>, Error>> + Send;

    /// Fetches candles, oldest first.
    fn candles(
        &self,
        id: &InstrumentId,
        request: CandleRequest,
    ) -> impl Future<Output = Result<Vec<Candle>, Error>> + Send;
}

/// Kind of public data to stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MarketChannel {
    /// Order book.
    Book,
    /// Public trades.
    Trades,
}

/// Streams public market data.
pub trait MarketStream: Venue {
    /// Subscribes to every channel for every instrument given. Returns once the
    /// subscriptions are active.
    fn market_events(
        &self,
        ids: &[InstrumentId],
        channels: &[MarketChannel],
    ) -> impl Future<Output = Result<EventStream<MarketEvent>, Error>> + Send;
}

/// Reads balances.
pub trait AccountRead: Venue {
    /// Fetches cash and collateral.
    fn balances(&self) -> impl Future<Output = Result<Vec<Balance>, Error>> + Send;

    /// Fetches how much can be spent on opening orders for the instrument.
    fn buying_power(&self, id: &InstrumentId) -> impl Future<Output = Result<Money, Error>> + Send;
}

/// Reads futures positions or stock holdings.
pub trait PositionRead: Venue {
    /// Fetches positions whose quantity is not zero.
    fn positions(&self) -> impl Future<Output = Result<Vec<Position>, Error>> + Send;
}

/// Places and cancels orders.
///
/// Nothing here is retried automatically. After [`SubmitOutcome::Unknown`],
/// use [`OrderEntry::lookup`] and decide what to do next.
///
/// Dropping one of these futures, for example with a timeout, also leaves the
/// outcome unknown. Keep a ticket from [`OrderEntry::prepare`],
/// [`OrderTicket::amend`] or [`OrderTicket::cancel`] to look it up.
pub trait OrderEntry: Venue {
    /// Validates an order without sending it.
    ///
    /// The ticket inside is available before submission, so callers that must
    /// survive a crash can store it first.
    fn prepare(
        &self,
        instrument: &Self::Instrument,
        request: OrderRequest<Self::OrderOptions>,
    ) -> Result<PreparedOrder<Self::OrderOptions>, Error>;

    /// Sends a prepared order once.
    fn submit(
        &self,
        order: PreparedOrder<Self::OrderOptions>,
    ) -> impl Future<Output = SubmitOutcome<OrderAck>> + Send;

    /// Requests cancellation of what remains of an order.
    fn cancel(
        &self,
        order: &OrderRef,
    ) -> impl Future<Output = SubmitOutcome<CancelAccepted>> + Send;

    /// Looks once for the order behind a ticket.
    fn lookup(&self, ticket: &OrderTicket) -> impl Future<Output = Result<Lookup, Error>> + Send;

    /// Validates and sends an order.
    fn place(
        &self,
        instrument: &Self::Instrument,
        request: OrderRequest<Self::OrderOptions>,
    ) -> impl Future<Output = SubmitOutcome<OrderAck>> + Send {
        let prepared = self.prepare(instrument, request);
        async move {
            match prepared {
                Ok(order) => self.submit(order).await,
                Err(error) => SubmitOutcome::NotSent(error),
            }
        }
    }
}

/// Changes open orders.
pub trait OrderAmend: OrderEntry {
    /// Changes the price and total quantity of an open limit order.
    ///
    /// Pass the latest known state of the order. Some venues issue a new order
    /// number, so continue with the reference in the acknowledgement.
    fn amend(
        &self,
        instrument: &Self::Instrument,
        order: &Order,
        change: Amendment,
    ) -> impl Future<Output = SubmitOutcome<OrderAck>> + Send;
}

/// Queries the caller's orders.
pub trait OrderQuery: Venue {
    /// Fetches the state of exactly this order number.
    ///
    /// An amended order that got a new number is reported as
    /// [`OrderStatus::Replaced`](crate::OrderStatus::Replaced), never as ended.
    fn order(&self, order: &OrderRef) -> impl Future<Output = Result<Order, Error>> + Send;

    /// Fetches open orders, for one instrument or for all.
    fn open_orders(
        &self,
        id: Option<&InstrumentId>,
    ) -> impl Future<Output = Result<Vec<Order>, Error>> + Send;

    /// Fetches fills of one instrument since a time, oldest first.
    fn fills(
        &self,
        id: &InstrumentId,
        since: Timestamp,
    ) -> impl Future<Output = Result<Vec<Fill>, Error>> + Send;
}

/// Streams events about the caller's orders.
pub trait OrderEvents: Venue {
    /// Subscribes to order updates and fills. Returns once the subscription is
    /// active, so the events of any order placed afterwards arrive.
    fn order_events(&self) -> impl Future<Output = Result<EventStream<OrderEvent>, Error>> + Send;
}

/// Whether orders can trade now.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SessionState {
    /// Trading is open.
    Open,
    /// Trading is closed.
    Closed {
        /// Next opening time, if known.
        next_open: Option<Timestamp>,
    },
    /// Trading is suspended.
    Halted,
    /// The state could not be determined. Never treat this as open.
    Unknown,
}

/// Reports trading sessions.
pub trait TradingSessions: Venue {
    /// Fetches the current session state of an instrument.
    fn session(
        &self,
        id: &InstrumentId,
    ) -> impl Future<Output = Result<SessionState, Error>> + Send;
}

/// How collateral is shared between positions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MarginMode {
    /// Collateral is shared.
    Cross,
    /// Collateral is assigned per position.
    Isolated,
}

/// Changes perpetual futures settings.
pub trait PerpSettings: Venue {
    /// Sets the leverage of an instrument.
    fn set_leverage(
        &self,
        id: &InstrumentId,
        leverage: u32,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    /// Sets the margin mode of an instrument.
    fn set_margin_mode(
        &self,
        id: &InstrumentId,
        mode: MarginMode,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}
