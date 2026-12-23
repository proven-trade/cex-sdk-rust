//! Orders.

use serde::{Deserialize, Serialize};

use crate::{Price, Qty};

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
