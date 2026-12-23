//! Orders.

use serde::{Deserialize, Serialize};

use crate::{ClientOrderId, InstrumentId, OrderId, Price, Qty, Timestamp};

/// Direction of an order or trade.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Side {
    /// Buy.
    Buy,
    /// Sell.
    Sell,
}

/// Whether an order may open exposure or only shrink it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PositionEffect {
    /// May open or enlarge a position.
    Open,
    /// May only reduce an existing position or holding.
    Reduce,
}

/// How long an order stays in force.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeInForce {
    /// Rest on the book for the venue's standard duration. The acknowledgement
    /// reports what was applied, such as [`TimeInForce::Gtc`] or
    /// [`TimeInForce::Day`].
    Resting,
    /// Good until canceled.
    Gtc,
    /// Fill what is possible immediately and cancel the rest.
    Ioc,
    /// Fill completely and immediately, or cancel.
    Fok,
    /// Valid for the current trading day.
    Day,
}

/// Pricing of an order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OrderKind {
    /// Execute at this price or better.
    Limit(Price),
    /// Execute at the best available price.
    Market,
}

impl OrderKind {
    /// Returns the limit price, if there is one.
    pub fn price(&self) -> Option<Price> {
        match self {
            Self::Limit(price) => Some(*price),
            Self::Market => None,
        }
    }
}

/// A new order. `O` carries options that only one venue understands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRequest<O> {
    /// Buy or sell.
    pub side: Side,
    /// Open or reduce.
    pub effect: PositionEffect,
    /// Limit or market.
    pub kind: OrderKind,
    /// Quantity in the instrument's unit.
    pub qty: Qty,
    /// Requested duration. Market orders ignore the book, so adapters treat
    /// [`TimeInForce::Resting`] on them as the venue default.
    pub tif: TimeInForce,
    /// Venue-specific options.
    pub options: O,
}

impl<O: Default> OrderRequest<O> {
    /// Creates a resting limit order.
    pub fn limit(side: Side, effect: PositionEffect, price: Price, qty: Qty) -> Self {
        Self::with_kind(side, effect, OrderKind::Limit(price), qty)
    }

    /// Creates a market order.
    pub fn market(side: Side, effect: PositionEffect, qty: Qty) -> Self {
        Self::with_kind(side, effect, OrderKind::Market, qty)
    }

    fn with_kind(side: Side, effect: PositionEffect, kind: OrderKind, qty: Qty) -> Self {
        Self {
            side,
            effect,
            kind,
            qty,
            tif: TimeInForce::Resting,
            options: O::default(),
        }
    }
}

/// Everything needed to find an accepted order again.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OrderRef {
    /// Instrument.
    pub instrument: InstrumentId,
    /// Venue order number.
    pub order_id: OrderId,
    /// Extra routing value some venues require to cancel, such as the branch
    /// number of a Korean broker.
    pub routing: Option<String>,
}

/// Life cycle state of an order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OrderStatus {
    /// Sent, not yet accepted.
    Pending,
    /// Accepted without fills.
    Accepted,
    /// Partly filled and still open.
    PartiallyFilled,
    /// Completely filled.
    Filled,
    /// Canceled. Earlier fills still count.
    Canceled,
    /// Rejected by the venue.
    Rejected,
    /// Ended by its time in force.
    Expired,
    /// Lives on under the number in [`Order::replaced_by`].
    Replaced,
    /// The venue reported a state the SDK does not know.
    Unknown,
}

impl OrderStatus {
    /// Reports whether the order is over.
    ///
    /// [`OrderStatus::Replaced`] is not: the order continues under a new number.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Canceled | Self::Rejected | Self::Expired
        )
    }
}

/// Current state of an order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    /// Reference for later requests.
    pub reference: OrderRef,
    /// Client-chosen identifier, if any.
    pub client_order_id: Option<ClientOrderId>,
    /// Buy or sell.
    pub side: Side,
    /// Limit or market. `None` for venue-specific types, which orders placed
    /// outside this SDK can have; see [`Order::venue_kind`].
    pub kind: Option<OrderKind>,
    /// The venue's own order type code.
    pub venue_kind: Option<String>,
    /// Applied duration, if the venue reports it.
    pub tif: Option<TimeInForce>,
    /// Whether the order may open exposure, if the venue reports it.
    pub effect: Option<PositionEffect>,
    /// Total ordered quantity.
    pub qty: Qty,
    /// Quantity filled so far.
    pub filled: Qty,
    /// Average fill price.
    pub average_price: Option<Price>,
    /// Life cycle state.
    pub status: OrderStatus,
    /// The order that took over after an amendment, on venues that issue a new
    /// number. Set exactly when the status is [`OrderStatus::Replaced`].
    pub replaced_by: Option<OrderRef>,
    /// Acceptance time.
    pub created_at: Option<Timestamp>,
}

/// New values for an open limit order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Amendment {
    /// New limit price.
    pub price: Price,
    /// New total quantity, including what is already filled.
    pub qty: Qty,
}

/// One execution of the caller's order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fill {
    /// Order that traded.
    pub order: OrderRef,
    /// Venue execution number, if published. Use it to drop duplicates.
    pub id: Option<String>,
    /// Buy or sell.
    pub side: Side,
    /// Execution price.
    pub price: Price,
    /// Executed quantity.
    pub qty: Qty,
    /// Total filled quantity of the order after this execution, if published.
    pub cumulative: Option<Qty>,
    /// Execution time.
    pub time: Timestamp,
}
