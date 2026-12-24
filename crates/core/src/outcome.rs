//! What happened to a submitted order.

use serde::{Deserialize, Serialize};

use crate::{
    Amendment, ClientOrderId, Error, InstrumentId, Order, OrderKind, OrderRef, OrderRequest, Qty,
    Side, TimeInForce, Timestamp,
};

/// Result of sending an order, amendment or cancellation.
///
/// The SDK never resends any of these by itself.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use = "an unknown outcome may be a live order"]
pub enum SubmitOutcome<T> {
    /// The venue accepted the request.
    Accepted(T),
    /// The venue definitely refused the request.
    Rejected(Rejection),
    /// The request certainly never left this process.
    NotSent(Error),
    /// The request may have reached the venue. Use the ticket to look it up
    /// before sending anything similar again.
    Unknown(OrderTicket),
}

/// Refusal by the venue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rejection(pub Error);

/// Acceptance of an order or amendment. It does not mean the order traded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderAck {
    /// Reference for later requests.
    pub order: OrderRef,
    /// Client-chosen identifier, if the venue supports one.
    pub client_order_id: Option<ClientOrderId>,
    /// Duration that was applied, never [`TimeInForce::Resting`].
    pub effective_tif: Option<TimeInForce>,
}

/// Acceptance of a cancel request. The order may still trade until its status
/// says otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelAccepted;

/// What a ticket tried to do.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TicketAction {
    /// Create an order.
    Place {
        /// Buy or sell.
        side: Side,
        /// Limit or market.
        kind: OrderKind,
        /// Ordered quantity.
        qty: Qty,
        /// The venue's own order type code.
        venue_kind: Option<String>,
    },
    /// Change an order.
    Amend {
        /// The order as it was before the change.
        order: OrderRef,
        /// Requested values.
        change: Amendment,
    },
    /// Cancel this order.
    Cancel(OrderRef),
}

/// Record of a request, sufficient to look for its result later.
///
/// Serializable, so callers can store it before submitting. It holds no
/// credentials or account numbers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderTicket {
    /// Instrument.
    pub instrument: InstrumentId,
    /// Attempted action.
    pub action: TicketAction,
    /// Client-chosen identifier, if the venue supports one.
    pub client_order_id: Option<ClientOrderId>,
    /// When the request was prepared.
    pub created_at: Timestamp,
}

impl OrderTicket {
    /// Creates the ticket of an amendment, to store before requesting it.
    pub fn amend(order: &OrderRef, change: Amendment, now: Timestamp) -> Self {
        let action = TicketAction::Amend {
            order: order.clone(),
            change,
        };
        Self::for_change(order, action, now)
    }

    /// Creates the ticket of a cancellation, to store before requesting it.
    pub fn cancel(order: &OrderRef, now: Timestamp) -> Self {
        Self::for_change(order, TicketAction::Cancel(order.clone()), now)
    }

    fn for_change(order: &OrderRef, action: TicketAction, now: Timestamp) -> Self {
        Self {
            instrument: order.instrument.clone(),
            action,
            client_order_id: None,
            created_at: now,
        }
    }
}

/// A validated order that can be submitted once.
///
/// It cannot be cloned, so sending the same prepared order twice does not
/// compile:
///
/// ```compile_fail,E0382
/// use cex_core::{OrderEntry, PreparedOrder};
///
/// async fn twice<V: OrderEntry>(venue: &V, order: PreparedOrder<V::OrderOptions>) {
///     let _ = venue.submit(order).await;
///     let _ = venue.submit(order).await;
/// }
/// ```
#[derive(Debug, PartialEq, Eq)]
#[must_use = "a prepared order does nothing until submitted"]
pub struct PreparedOrder<O> {
    ticket: OrderTicket,
    request: OrderRequest<O>,
    scope: Option<String>,
}

impl<O> PreparedOrder<O> {
    /// Joins a validated request with its ticket. Called by adapters.
    pub fn new(ticket: OrderTicket, request: OrderRequest<O>) -> Self {
        Self {
            ticket,
            request,
            scope: None,
        }
    }

    /// Associates the prepared request with an adapter's non-secret account
    /// fingerprint. This is local metadata, never sent to the venue.
    pub fn scoped(mut self, scope: &str) -> Self {
        self.scope = Some(scope.to_owned());
        self
    }

    /// Checks the original account before consuming this request.
    pub fn belongs_to(&self, scope: &str) -> bool {
        self.scope.as_deref() == Some(scope)
    }

    /// Returns the ticket, which can be stored before submission.
    pub fn ticket(&self) -> &OrderTicket {
        &self.ticket
    }

    /// Returns the request.
    pub fn request(&self) -> &OrderRequest<O> {
        &self.request
    }

    /// Splits the order. Called by adapters when sending.
    pub fn into_parts(self) -> (OrderTicket, OrderRequest<O>) {
        (self.ticket, self.request)
    }
}

/// How an order was matched to a ticket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MatchBasis {
    /// An identifier matched, so it is certainly the same order.
    ExactId,
    /// Only instrument, side, price, quantity and time matched. An identical
    /// order from another source would look the same.
    Attributes,
}

/// Result of looking for the order behind a ticket.
///
/// The answer is always the order as it lives now. Where amending issues a new
/// order number, adapters follow it for every kind of ticket, so a live order
/// is never reported as ended.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(
    clippy::large_enum_variant,
    reason = "lookups are rare and network-bound"
)]
pub enum Lookup {
    /// One order matched.
    Found {
        /// The order.
        order: Order,
        /// How certain the match is.
        matched: MatchBasis,
    },
    /// Nothing is visible yet. The order may still appear later.
    NotFound,
    /// Several orders matched equally well.
    Ambiguous(Vec<Order>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OrderId, OrderStatus, VenueId};

    #[test]
    fn tickets_survive_serialization() {
        let instrument = InstrumentId::new(VenueId::new("kis"), "005930");
        let place = OrderTicket {
            instrument: instrument.clone(),
            action: TicketAction::Place {
                side: Side::Buy,
                kind: OrderKind::Limit("70100.0".parse().unwrap()),
                qty: "3".parse().unwrap(),
                venue_kind: Some("00".into()),
            },
            client_order_id: None,
            created_at: Timestamp(1_766_448_000_123),
        };
        let cancel = OrderTicket {
            action: TicketAction::Cancel(OrderRef {
                instrument,
                order_id: OrderId::new("0000117057"),
                routing: Some("91252".into()),
            }),
            ..place.clone()
        };
        let TicketAction::Cancel(order) = &cancel.action else {
            unreachable!()
        };
        let change = Amendment {
            price: "70200".parse().unwrap(),
            qty: "2".parse().unwrap(),
        };
        let amend = OrderTicket::amend(order, change, Timestamp(5));
        for ticket in [place, cancel, amend] {
            let json = serde_json::to_string(&ticket).unwrap();
            assert_eq!(serde_json::from_str::<OrderTicket>(&json).unwrap(), ticket);
        }
    }

    #[test]
    fn only_finished_orders_are_terminal() {
        use OrderStatus::*;
        for status in [Filled, Canceled, Rejected, Expired] {
            assert!(status.is_terminal(), "{status:?}");
        }
        for status in [Pending, Accepted, PartiallyFilled, Replaced, Unknown] {
            assert!(!status.is_terminal(), "{status:?}");
        }
    }
}
