//! In-memory venues.

use std::sync::{Mutex, MutexGuard, PoisonError};

use cex_core::{
    Amendment, CancelAccepted, ClientOrderId, EquityInstrument, EquityKind, Error, ErrorKind,
    EventStream, Fill, Instrument, InstrumentId, Level, Lookup, MarginMode, MarketChannel,
    MarketEvent, MarketStream, MatchBasis, Order, OrderAck, OrderAmend, OrderBook, OrderEntry,
    OrderId, OrderKind, OrderQuery, OrderRef, OrderRequest, OrderStatus, OrderTicket,
    PerpInstrument, PerpSettings, Position, PositionEffect, PositionRead, PreparedOrder, Price,
    Qty, Rejection, Side, SubmitOutcome, TickTable, TicketAction, TimeInForce, Timestamp, Venue,
    VenueId,
};
use rust_decimal::Decimal;

/// Failure to simulate on the next request. Each is used once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The connection fails before anything is sent.
    BeforeSend,
    /// The venue accepts the request but the response is lost.
    AfterAccept,
    /// The venue refuses the request.
    Reject,
}

/// What distinguishes one fake venue from another.
pub trait Profile: Send + Sync + 'static {
    /// Product type.
    type Instrument: Instrument;
    /// Venue identifier.
    const ID: VenueId;
    /// Time in force used for resting orders.
    const RESTING: TimeInForce;
    /// Whether orders carry a client identifier.
    const CLIENT_IDS: bool;
    /// Whether selling may open a short position.
    const SHORTS: bool;
    /// Whether amending issues a new order number.
    const AMEND_RENUMBERS: bool;

    /// The single product this venue lists.
    fn listed() -> Self::Instrument;
    /// Best bid and ask, which never move.
    fn quote() -> (Price, Price);
}

fn price(value: i64) -> Price {
    Price::new(Decimal::from(value))
}

/// Futures exchange with client order identifiers.
#[derive(Debug)]
pub struct PerpProfile;

impl Profile for PerpProfile {
    type Instrument = PerpInstrument;
    const ID: VenueId = VenueId::new("fake-perp");
    const RESTING: TimeInForce = TimeInForce::Gtc;
    const CLIENT_IDS: bool = true;
    const SHORTS: bool = true;
    const AMEND_RENUMBERS: bool = false;

    fn listed() -> PerpInstrument {
        PerpInstrument {
            id: InstrumentId::new(Self::ID, "BTCUSDT"),
            base: "BTC".into(),
            quote: "USDT".into(),
            settle: "USDT".into(),
            tick: Price::new(Decimal::new(1, 1)),
            step: Qty::new(Decimal::new(1, 3)),
            min_qty: Qty::new(Decimal::new(1, 3)),
            min_notional: None,
            updated_at: Timestamp(0),
        }
    }

    fn quote() -> (Price, Price) {
        (price(90_000), price(90_001))
    }
}

/// Stock broker without client order identifiers.
#[derive(Debug)]
pub struct EquityProfile;

impl Profile for EquityProfile {
    type Instrument = EquityInstrument;
    const ID: VenueId = VenueId::new("fake-equity");
    const RESTING: TimeInForce = TimeInForce::Day;
    const CLIENT_IDS: bool = false;
    const SHORTS: bool = false;
    const AMEND_RENUMBERS: bool = true;

    fn listed() -> EquityInstrument {
        let bands = vec![(price(0), price(50)), (price(50_000), price(100))];
        EquityInstrument {
            id: InstrumentId::new(Self::ID, "005930"),
            name: "Samsung Electronics".into(),
            market: "KOSPI".into(),
            kind: EquityKind::Stock,
            ticks: TickTable::new(bands).expect("the table is well formed"),
            lot: Qty::new(Decimal::ONE),
            price_limits: None,
            halted: false,
            updated_at: Timestamp(0),
        }
    }

    fn quote() -> (Price, Price) {
        (price(80_000), price(80_100))
    }
}

#[derive(Debug, Default)]
struct State {
    orders: Vec<Order>,
    net: Decimal,
    prepared: i64,
    submissions: usize,
    fault: Option<Fault>,
    /// Original and replacement of every renumbered order.
    replaced: Vec<(OrderRef, OrderRef)>,
}

impl State {
    fn latest(&self, order: &OrderRef) -> OrderRef {
        let mut current = order;
        while let Some((_, next)) = self.replaced.iter().find(|(old, _)| old == current) {
            current = next;
        }
        current.clone()
    }

    fn find(&mut self, reference: &OrderRef) -> Result<&mut Order, Error> {
        self.orders
            .iter_mut()
            .find(|order| order.reference == *reference)
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "no such order"))
    }
}

/// In-memory venue with one product and a fixed quote.
#[derive(Debug)]
pub struct FakeVenue<P> {
    state: Mutex<State>,
    profile: std::marker::PhantomData<fn() -> P>,
}

/// Fake futures exchange.
pub type FakePerp = FakeVenue<PerpProfile>;
/// Fake stock broker.
pub type FakeEquity = FakeVenue<EquityProfile>;

impl<P: Profile> Default for FakeVenue<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Profile> FakeVenue<P> {
    /// Creates a venue without orders or positions.
    pub fn new() -> Self {
        Self {
            state: Mutex::default(),
            profile: std::marker::PhantomData,
        }
    }

    /// Returns the listed product.
    pub fn listed(&self) -> P::Instrument {
        P::listed()
    }

    /// Simulates a failure on the next request.
    pub fn inject(&self, fault: Fault) {
        self.state().fault = Some(fault);
    }

    /// Counts the order requests that reached the venue.
    pub fn submissions(&self) -> usize {
        self.state().submissions
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn send<T>(
        &self,
        ticket: OrderTicket,
        handle: impl FnOnce(&mut State) -> Result<T, Error>,
    ) -> SubmitOutcome<T> {
        let mut state = self.state();
        let fault = state.fault.take();
        if fault == Some(Fault::BeforeSend) {
            return SubmitOutcome::NotSent(Error::new(ErrorKind::Network, "connection refused"));
        }
        state.submissions += 1;
        if fault == Some(Fault::Reject) {
            let error = Error::new(ErrorKind::Venue, "refused by the venue");
            return SubmitOutcome::Rejected(Rejection(error));
        }
        match handle(&mut state) {
            _ if fault == Some(Fault::AfterAccept) => SubmitOutcome::Unknown(ticket),
            Ok(value) => SubmitOutcome::Accepted(value),
            Err(error) => SubmitOutcome::Rejected(Rejection(error)),
        }
    }

    fn change_ticket(&self, order: &OrderRef, action: TicketAction) -> OrderTicket {
        OrderTicket {
            instrument: order.instrument.clone(),
            action,
            client_order_id: None,
            created_at: Timestamp(0),
        }
    }
}

impl<P: Profile> Venue for FakeVenue<P> {
    type Instrument = P::Instrument;
    type OrderOptions = ();

    fn id(&self) -> VenueId {
        P::ID
    }
}

impl<P: Profile> OrderEntry for FakeVenue<P> {
    fn prepare(
        &self,
        instrument: &P::Instrument,
        request: OrderRequest<()>,
    ) -> Result<PreparedOrder<()>, Error> {
        instrument.check(&request.kind, request.qty, Timestamp(0))?;
        if !P::SHORTS && (request.side == Side::Sell) != (request.effect == PositionEffect::Reduce)
        {
            return Err(Error::unsupported(
                "stock buys open holdings and stock sells reduce them",
            ));
        }
        if ![TimeInForce::Resting, P::RESTING].contains(&request.tif) {
            return Err(Error::unsupported("time in force"));
        }
        let mut state = self.state();
        state.prepared += 1;
        let ticket = OrderTicket {
            instrument: instrument.id().clone(),
            action: TicketAction::Place {
                side: request.side,
                kind: request.kind,
                qty: request.qty,
                venue_kind: None,
            },
            client_order_id: P::CLIENT_IDS
                .then(|| ClientOrderId::new(format!("c{}", state.prepared))),
            created_at: Timestamp(0),
        };
        Ok(PreparedOrder::new(ticket, request))
    }

    async fn submit(&self, order: PreparedOrder<()>) -> SubmitOutcome<OrderAck> {
        let (ticket, request) = order.into_parts();
        let client_order_id = ticket.client_order_id.clone();
        let instrument = ticket.instrument.clone();
        self.send(ticket, |state| {
            let signed = match request.side {
                Side::Buy => request.qty.get(),
                Side::Sell => -request.qty.get(),
            };
            let after = state.net + signed;
            let shrinks = after.abs() < state.net.abs()
                && (after.is_zero() || after.is_sign_negative() == state.net.is_sign_negative());
            if request.effect == PositionEffect::Reduce && !shrinks {
                return Err(Error::new(
                    ErrorKind::InsufficientBalance,
                    "nothing to reduce",
                ));
            }
            let (bid, ask) = P::quote();
            let trades = match (request.side, request.kind) {
                (_, OrderKind::Market) => true,
                (Side::Buy, OrderKind::Limit(limit)) => limit >= ask,
                (Side::Sell, OrderKind::Limit(limit)) => limit <= bid,
            };
            let traded_at = if request.side == Side::Buy { ask } else { bid };
            if trades {
                state.net = after;
            }
            let reference = OrderRef {
                instrument,
                order_id: OrderId::new((state.orders.len() + 1).to_string()),
                routing: None,
            };
            state.orders.push(Order {
                reference: reference.clone(),
                client_order_id: client_order_id.clone(),
                side: request.side,
                kind: request.kind,
                qty: request.qty,
                filled: if trades { request.qty } else { Qty::ZERO },
                average_price: trades.then_some(traded_at),
                status: if trades {
                    OrderStatus::Filled
                } else {
                    OrderStatus::Accepted
                },
                created_at: Some(Timestamp(0)),
            });
            Ok(OrderAck {
                order: reference,
                client_order_id,
                effective_tif: Some(P::RESTING),
            })
        })
    }

    async fn cancel(&self, order: &OrderRef) -> SubmitOutcome<CancelAccepted> {
        let ticket = self.change_ticket(order, TicketAction::Cancel(order.clone()));
        self.send(ticket, |state| {
            let order = state.find(order)?;
            if order.status.is_terminal() {
                return Err(Error::new(ErrorKind::NotFound, "the order is not open"));
            }
            order.status = OrderStatus::Canceled;
            Ok(CancelAccepted)
        })
    }

    async fn lookup(&self, ticket: &OrderTicket) -> Result<Lookup, Error> {
        let mut state = self.state();
        let (side, kind, qty) = match &ticket.action {
            TicketAction::Amend { order, .. } | TicketAction::Cancel(order) => {
                let latest = match &ticket.action {
                    TicketAction::Amend { .. } => state.latest(order),
                    _ => order.clone(),
                };
                return Ok(match state.find(&latest) {
                    Ok(order) => Lookup::Found {
                        order: order.clone(),
                        matched: MatchBasis::ExactId,
                    },
                    Err(_) => Lookup::NotFound,
                });
            }
            TicketAction::Place {
                side, kind, qty, ..
            } => (*side, *kind, *qty),
        };
        let mut found: Vec<Order> = state
            .orders
            .iter()
            .filter(|order| match &ticket.client_order_id {
                Some(id) => order.client_order_id.as_ref() == Some(id),
                None => (order.side, order.kind, order.qty) == (side, kind, qty),
            })
            .cloned()
            .collect();
        let matched = if ticket.client_order_id.is_some() {
            MatchBasis::ExactId
        } else {
            MatchBasis::Attributes
        };
        Ok(match (found.pop(), found.is_empty()) {
            (None, _) => Lookup::NotFound,
            (Some(order), true) => Lookup::Found { order, matched },
            (Some(order), false) => {
                found.push(order);
                Lookup::Ambiguous(found)
            }
        })
    }
}

impl<P: Profile> OrderAmend for FakeVenue<P> {
    async fn amend(
        &self,
        instrument: &P::Instrument,
        order: &Order,
        change: Amendment,
    ) -> SubmitOutcome<OrderAck> {
        let kind = OrderKind::Limit(change.price);
        if let Err(error) = instrument.check(&kind, change.qty, Timestamp(0)) {
            return SubmitOutcome::NotSent(error.into());
        }
        let ticket = self.change_ticket(
            &order.reference,
            TicketAction::Amend {
                order: order.reference.clone(),
                change,
            },
        );
        self.send(ticket, |state| {
            let next_id = OrderId::new((state.orders.len() + 1).to_string());
            let current = state.find(&order.reference)?;
            if current.status.is_terminal() {
                return Err(Error::new(ErrorKind::NotFound, "the order is not open"));
            }
            let mut amended = current.clone();
            amended.kind = kind;
            amended.qty = change.qty;
            if P::AMEND_RENUMBERS {
                current.status = OrderStatus::Canceled;
                amended.reference.order_id = next_id;
                state.orders.push(amended.clone());
                state
                    .replaced
                    .push((order.reference.clone(), amended.reference.clone()));
            } else {
                *current = amended.clone();
            }
            Ok(OrderAck {
                order: amended.reference,
                client_order_id: amended.client_order_id,
                effective_tif: Some(P::RESTING),
            })
        })
    }
}

impl<P: Profile> OrderQuery for FakeVenue<P> {
    async fn order(&self, order: &OrderRef) -> Result<Order, Error> {
        self.state().find(order).cloned()
    }

    async fn open_orders(&self, id: Option<&InstrumentId>) -> Result<Vec<Order>, Error> {
        let state = self.state();
        let open = state.orders.iter().filter(|order| {
            !order.status.is_terminal() && id.is_none_or(|id| *id == order.reference.instrument)
        });
        Ok(open.cloned().collect())
    }

    async fn fills(&self, id: &InstrumentId, _since: Timestamp) -> Result<Vec<Fill>, Error> {
        let state = self.state();
        let fills = state.orders.iter().filter_map(|order| {
            let price = order.average_price?;
            (order.reference.instrument == *id).then(|| Fill {
                order: order.reference.clone(),
                id: Some(order.reference.order_id.to_string()),
                side: order.side,
                price,
                qty: order.filled,
                cumulative: Some(order.filled),
                time: Timestamp(0),
            })
        });
        Ok(fills.collect())
    }
}

impl<P: Profile> PositionRead for FakeVenue<P> {
    async fn positions(&self) -> Result<Vec<Position>, Error> {
        let net = self.state().net;
        if net.is_zero() {
            return Ok(Vec::new());
        }
        Ok(vec![Position {
            instrument: P::listed().id().clone(),
            net,
            closable: Some(Qty::new(net.abs())),
            entry_price: None,
            unrealized: None,
        }])
    }
}

impl<P: Profile> MarketStream for FakeVenue<P> {
    async fn market_events(
        &self,
        ids: &[InstrumentId],
        channels: &[MarketChannel],
    ) -> Result<EventStream<MarketEvent>, Error> {
        if channels != [MarketChannel::Book] {
            return Err(Error::unsupported("only the book channel is simulated"));
        }
        let (bid, ask) = P::quote();
        let level = |price| {
            vec![Level {
                price,
                qty: Qty::new(Decimal::ONE_HUNDRED),
            }]
        };
        let books: Vec<_> = ids
            .iter()
            .map(|id| {
                Ok(MarketEvent::Book(OrderBook {
                    instrument: id.clone(),
                    bids: level(bid),
                    asks: level(ask),
                    time: None,
                }))
            })
            .collect();
        Ok(Box::pin(futures_util::stream::iter(books)))
    }
}

impl PerpSettings for FakePerp {
    async fn set_leverage(&self, _id: &InstrumentId, leverage: u32) -> Result<(), Error> {
        if leverage == 0 {
            return Err(Error::new(
                ErrorKind::Validation,
                "leverage must be positive",
            ));
        }
        Ok(())
    }

    async fn set_margin_mode(&self, _id: &InstrumentId, _mode: MarginMode) -> Result<(), Error> {
        Ok(())
    }
}
