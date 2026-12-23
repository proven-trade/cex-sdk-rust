//! Orders.

use cex_core::{
    Amendment, CancelAccepted, ClientOrderId, Error, ErrorKind, Fill, Instrument, InstrumentId,
    Lookup, MatchBasis, Order, OrderAck, OrderAmend, OrderEntry, OrderId, OrderKind, OrderQuery,
    OrderRef, OrderRequest, OrderStatus, OrderTicket, PerpInstrument, PositionEffect,
    PreparedOrder, Price, Qty, Side, SubmitOutcome, TicketAction, TimeInForce, Timestamp,
    ValidationError,
};
use cex_runtime::Priority;
use serde::Deserialize;

use crate::client::Usdm;
use crate::error::decode;
use crate::private::{Failure, Method, outcome};
use cex_runtime::Query;

const ORDER: &str = "/fapi/v1/order";
/// Most fills Binance returns at once.
const PAGE: usize = 1000;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// Position an order belongs to in hedge mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PositionSide {
    /// The long position.
    Long,
    /// The short position.
    Short,
}

/// Binance-specific order options.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UsdmOptions {
    /// Your own identifier, at most 36 characters of `A-Z a-z 0-9 . : / _ -`.
    /// The SDK creates one if this is `None`.
    pub client_order_id: Option<ClientOrderId>,
    /// Required in hedge mode and refused by the venue in one-way mode.
    pub position_side: Option<PositionSide>,
    /// Cancel the order instead of letting it take liquidity.
    pub post_only: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OrderWire {
    pub(crate) order_id: i64,
    pub(crate) symbol: String,
    pub(crate) status: String,
    pub(crate) client_order_id: String,
    pub(crate) side: SideWire,
    #[serde(rename = "type")]
    pub(crate) kind: String,
    pub(crate) time_in_force: String,
    pub(crate) price: Price,
    pub(crate) avg_price: Option<Price>,
    pub(crate) orig_qty: Qty,
    pub(crate) executed_qty: Qty,
    #[serde(default)]
    pub(crate) reduce_only: bool,
    #[serde(default)]
    pub(crate) close_position: bool,
    pub(crate) position_side: String,
    pub(crate) time: Option<i64>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum SideWire {
    Buy,
    Sell,
}

impl From<SideWire> for Side {
    fn from(side: SideWire) -> Self {
        match side {
            SideWire::Buy => Self::Buy,
            SideWire::Sell => Self::Sell,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FillWire {
    id: i64,
    order_id: i64,
    price: Price,
    qty: Qty,
    side: SideWire,
    time: i64,
}

pub(crate) fn side_code(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

pub(crate) fn status(code: &str) -> OrderStatus {
    match code {
        "NEW" => OrderStatus::Accepted,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
        _ => OrderStatus::Unknown,
    }
}

pub(crate) fn time_in_force(code: &str) -> Option<TimeInForce> {
    match code {
        // Post-only orders also rest until canceled.
        "GTC" | "GTX" => Some(TimeInForce::Gtc),
        "IOC" => Some(TimeInForce::Ioc),
        "FOK" => Some(TimeInForce::Fok),
        _ => None,
    }
}

pub(crate) fn kind(code: &str, price: Price) -> Option<OrderKind> {
    match code {
        "LIMIT" => Some(OrderKind::Limit(price)),
        "MARKET" => Some(OrderKind::Market),
        _ => None,
    }
}

/// In hedge mode the position side decides, elsewhere the reduce-only flag.
pub(crate) fn effect(side: Side, position_side: &str, reduces: bool) -> PositionEffect {
    match (position_side, side) {
        ("LONG", Side::Sell) | ("SHORT", Side::Buy) => PositionEffect::Reduce,
        ("LONG" | "SHORT", _) => PositionEffect::Open,
        _ if reduces => PositionEffect::Reduce,
        _ => PositionEffect::Open,
    }
}

/// Creates an identifier that no other request uses.
pub(crate) fn new_client_id() -> ClientOrderId {
    ClientOrderId::new(format!(
        "cx{:016x}{:016x}",
        fastrand::u64(..),
        fastrand::u64(..)
    ))
}

pub(crate) fn check_client_id(id: &ClientOrderId) -> Result<(), Error> {
    let text = id.as_str();
    let allowed = |byte: u8| byte.is_ascii_alphanumeric() || b".:/_-".contains(&byte);
    if (1..=36).contains(&text.len()) && text.bytes().all(allowed) {
        return Ok(());
    }
    let message = "a client order id has 1 to 36 characters of A-Z a-z 0-9 . : / _ -";
    Err(Error::new(ErrorKind::Validation, message))
}

/// Checks the order rules of an instrument. The minimum value does not apply to
/// orders that reduce a position.
pub(crate) fn check_rules(
    instrument: &PerpInstrument,
    kind: &OrderKind,
    qty: Qty,
    effect: PositionEffect,
    now: Timestamp,
) -> Result<(), ValidationError> {
    match instrument.check(kind, qty, now) {
        Err(ValidationError::MinNotional { .. }) if effect == PositionEffect::Reduce => Ok(()),
        result => result,
    }
}

/// Chooses Binance's code for how long an order stays in force.
fn time_code(request: &OrderRequest<UsdmOptions>) -> Result<Option<&'static str>, Error> {
    let post_only = request.options.post_only;
    match (request.kind, request.tif, post_only) {
        (OrderKind::Market, TimeInForce::Resting, false) => Ok(None),
        (OrderKind::Market, ..) => Err(Error::unsupported(
            "market orders take neither a duration nor post-only",
        )),
        (_, TimeInForce::Resting | TimeInForce::Gtc, true) => Ok(Some("GTX")),
        (_, _, true) => Err(Error::unsupported("post-only orders must rest on the book")),
        (_, TimeInForce::Resting | TimeInForce::Gtc, _) => Ok(Some("GTC")),
        (_, TimeInForce::Ioc, _) => Ok(Some("IOC")),
        (_, TimeInForce::Fok, _) => Ok(Some("FOK")),
        (_, TimeInForce::Day, _) => Err(Error::unsupported("Binance has no day orders")),
    }
}

/// Returns the position side or reduce-only parameter.
pub(crate) fn position_parameter(
    side: Side,
    requested: PositionEffect,
    position: Option<PositionSide>,
) -> Result<Option<(&'static str, &'static str)>, Error> {
    let Some(position) = position else {
        let reduces = requested == PositionEffect::Reduce;
        return Ok(reduces.then_some(("reduceOnly", "true")));
    };
    let code = match position {
        PositionSide::Long => "LONG",
        PositionSide::Short => "SHORT",
    };
    if effect(side, code, false) == requested {
        return Ok(Some(("positionSide", code)));
    }
    let message = "side, position side and position effect contradict each other";
    Err(Error::new(ErrorKind::Validation, message))
}

fn kind_code(kind: OrderKind) -> &'static str {
    match kind {
        OrderKind::Limit(_) => "LIMIT",
        OrderKind::Market => "MARKET",
    }
}

impl Usdm {
    pub(crate) fn reference(&self, symbol: String, order_id: i64) -> OrderRef {
        OrderRef {
            instrument: InstrumentId::new(self.inner.venue.clone(), symbol),
            order_id: OrderId::new(order_id.to_string()),
            routing: None,
        }
    }

    pub(crate) fn order_from(&self, wire: OrderWire) -> Order {
        let side = wire.side.into();
        let reduces = wire.reduce_only || wire.close_position;
        Order {
            reference: self.reference(wire.symbol, wire.order_id),
            client_order_id: Some(ClientOrderId::new(wire.client_order_id)),
            side,
            kind: kind(&wire.kind, wire.price),
            tif: time_in_force(&wire.time_in_force),
            effect: Some(effect(side, &wire.position_side, reduces)),
            venue_kind: Some(wire.kind),
            qty: wire.orig_qty,
            filled: wire.executed_qty,
            average_price: wire.avg_price.filter(|price| *price > Price::ZERO),
            status: status(&wire.status),
            replaced_by: None,
            created_at: wire.time.map(Timestamp),
        }
    }

    fn acknowledge(&self, body: &[u8], limit: bool) -> Result<OrderAck, Failure> {
        let order: OrderWire = decode(body).map_err(Failure::Unknown)?;
        Ok(OrderAck {
            effective_tif: time_in_force(&order.time_in_force).filter(|_| limit),
            order: self.reference(order.symbol, order.order_id),
            client_order_id: Some(ClientOrderId::new(order.client_order_id)),
        })
    }

    fn by_number(&self, order: &OrderRef) -> Result<Query, Error> {
        Ok(Query::new()
            .with("symbol", self.symbol(&order.instrument)?)
            .with("orderId", order.order_id.as_str()))
    }

    async fn find(&self, query: Query) -> Result<Order, Error> {
        // This is how unknown outcomes are resolved, so it may use the reserve.
        let body = self
            .signed_with(Priority::Order, Method::Get, ORDER, query, 1)
            .await?;
        Ok(self.order_from(decode(&body)?))
    }

    async fn send_order(
        &self,
        ticket: &OrderTicket,
        request: OrderRequest<UsdmOptions>,
    ) -> Result<OrderAck, Failure> {
        let query = self
            .order_query(ticket, &request)
            .map_err(Failure::NotSent)?;
        let charges = self.order_charges();
        let body = self
            .mutate(Method::Post, ORDER, query, &charges, Priority::Order)
            .await?;
        self.acknowledge(&body, request.kind.price().is_some())
    }

    fn order_query(
        &self,
        ticket: &OrderTicket,
        request: &OrderRequest<UsdmOptions>,
    ) -> Result<Query, Error> {
        let mut query = Query::new()
            .with("symbol", self.symbol(&ticket.instrument)?)
            .with("side", side_code(request.side))
            .with("type", kind_code(request.kind))
            .with("quantity", request.qty);
        if let Some(price) = request.kind.price() {
            query = query.with("price", price);
        }
        if let Some(code) = time_code(request)? {
            query = query.with("timeInForce", code);
        }
        let position = request.options.position_side;
        if let Some((name, value)) = position_parameter(request.side, request.effect, position)? {
            query = query.with(name, value);
        }
        if let Some(id) = &ticket.client_order_id {
            query = query.with("newClientOrderId", id);
        }
        Ok(query.with("newOrderRespType", "ACK"))
    }

    fn check_amendment(
        &self,
        instrument: &PerpInstrument,
        order: &Order,
        change: Amendment,
    ) -> Result<Query, Error> {
        let invalid = |message: &str| Error::from(ValidationError::Other(message.into()));
        if instrument.id != order.reference.instrument {
            return Err(invalid("the order belongs to another instrument"));
        }
        if !matches!(order.kind, Some(OrderKind::Limit(_))) {
            return Err(Error::unsupported("only limit orders can be amended"));
        }
        if change.qty <= order.filled {
            return Err(invalid(
                "Binance would cancel the order, because this quantity is already filled",
            ));
        }
        let kind = OrderKind::Limit(change.price);
        let effect = order.effect.unwrap_or(PositionEffect::Open);
        check_rules(instrument, &kind, change.qty, effect, self.now())?;
        Ok(self
            .by_number(&order.reference)?
            .with("side", side_code(order.side))
            .with("quantity", change.qty)
            .with("price", change.price))
    }

    async fn send_amendment(&self, query: Query) -> Result<OrderAck, Failure> {
        let charges = self.order_charges();
        let body = self
            .mutate(Method::Put, ORDER, query, &charges, Priority::Order)
            .await?;
        self.acknowledge(&body, true)
    }

    async fn send_cancel(&self, order: &OrderRef) -> Result<CancelAccepted, Failure> {
        let query = self.by_number(order).map_err(Failure::NotSent)?;
        let charges = [self.weight(1)];
        let body = self
            .mutate(Method::Delete, ORDER, query, &charges, Priority::Cancel)
            .await?;
        self.acknowledge(&body, true).map(|_| CancelAccepted)
    }

    async fn fill_page(&self, query: Query) -> Result<Vec<FillWire>, Error> {
        let query = query.with("limit", PAGE);
        let body = self
            .signed(Method::Get, "/fapi/v1/userTrades", query, 5)
            .await?;
        decode(&body)
    }
}

impl OrderEntry for Usdm {
    fn prepare(
        &self,
        instrument: &PerpInstrument,
        request: OrderRequest<UsdmOptions>,
    ) -> Result<PreparedOrder<UsdmOptions>, Error> {
        let now = self.now();
        check_rules(instrument, &request.kind, request.qty, request.effect, now)?;
        let client_order_id = match &request.options.client_order_id {
            Some(id) => id.clone(),
            None => new_client_id(),
        };
        check_client_id(&client_order_id)?;
        let ticket = OrderTicket {
            instrument: instrument.id.clone(),
            action: TicketAction::Place {
                side: request.side,
                kind: request.kind,
                qty: request.qty,
                venue_kind: Some(kind_code(request.kind).into()),
            },
            client_order_id: Some(client_order_id),
            created_at: now,
        };
        // Finds unsupported combinations now instead of on submission.
        self.order_query(&ticket, &request)?;
        Ok(PreparedOrder::new(ticket, request))
    }

    async fn submit(&self, order: PreparedOrder<UsdmOptions>) -> SubmitOutcome<OrderAck> {
        let (ticket, request) = order.into_parts();
        let result = self.send_order(&ticket, request).await;
        outcome(result, ticket)
    }

    async fn cancel(&self, order: &OrderRef) -> SubmitOutcome<CancelAccepted> {
        let ticket = OrderTicket::cancel(order, self.now());
        outcome(self.send_cancel(order).await, ticket)
    }

    async fn lookup(&self, ticket: &OrderTicket) -> Result<Lookup, Error> {
        let query = match &ticket.action {
            TicketAction::Place { .. } => {
                let id = ticket.client_order_id.as_ref().ok_or_else(|| {
                    let message = "the ticket has no client order id";
                    Error::new(ErrorKind::Validation, message)
                })?;
                Query::new()
                    .with("symbol", self.symbol(&ticket.instrument)?)
                    .with("origClientOrderId", id)
            }
            TicketAction::Amend { order, .. } | TicketAction::Cancel(order) => {
                self.by_number(order)?
            }
        };
        match self.find(query).await {
            Ok(order) => Ok(Lookup::Found {
                order,
                matched: MatchBasis::ExactId,
            }),
            Err(error) if error.kind == ErrorKind::NotFound => Ok(Lookup::NotFound),
            Err(error) => Err(error),
        }
    }
}

impl OrderAmend for Usdm {
    async fn amend(
        &self,
        instrument: &PerpInstrument,
        order: &Order,
        change: Amendment,
    ) -> SubmitOutcome<OrderAck> {
        let query = match self.check_amendment(instrument, order, change) {
            Ok(query) => query,
            Err(error) => return SubmitOutcome::NotSent(error),
        };
        let ticket = OrderTicket::amend(&order.reference, change, self.now());
        outcome(self.send_amendment(query).await, ticket)
    }
}

impl OrderQuery for Usdm {
    async fn order(&self, order: &OrderRef) -> Result<Order, Error> {
        self.find(self.by_number(order)?).await
    }

    async fn open_orders(&self, id: Option<&InstrumentId>) -> Result<Vec<Order>, Error> {
        let (query, weight) = match id {
            Some(id) => (Query::new().with("symbol", self.symbol(id)?), 1),
            None => (Query::new(), 40),
        };
        let body = self
            .signed(Method::Get, "/fapi/v1/openOrders", query, weight)
            .await?;
        let orders: Vec<OrderWire> = decode(&body)?;
        Ok(orders
            .into_iter()
            .map(|order| self.order_from(order))
            .collect())
    }

    /// Binance keeps fills for about six months; older ones are not returned.
    async fn fills(&self, id: &InstrumentId, since: Timestamp) -> Result<Vec<Fill>, Error> {
        let symbol = self.symbol(id)?;
        let base = Query::new().with("symbol", symbol);
        self.sync_time_once().await?;
        let now = self.now().0;
        let mut start = since.0.max(now - 180 * DAY_MS);
        let mut fills: Vec<Fill> = Vec::new();
        // Fills of the millisecond that the next page starts with. Both sides
        // of a self-trade can share an identifier.
        let mut seen: Vec<(i64, i64, Side)> = Vec::new();
        while start <= now {
            // One request covers at most seven days.
            let end = start + 7 * DAY_MS - 1;
            let query = base.clone().with("startTime", start).with("endTime", end);
            let page = self.fill_page(query).await?;
            // A full page may end in the middle of a millisecond, so the next
            // one starts with that millisecond again.
            let next = match page.last() {
                Some(last) if page.len() == PAGE && last.time == start => {
                    let message = "too many fills in one millisecond to list them all";
                    return Err(Error::new(ErrorKind::Venue, message));
                }
                Some(last) if page.len() == PAGE => last.time,
                _ => end + 1,
            };
            let mut overlap = Vec::new();
            for fill in page.into_iter() {
                let key = (fill.id, fill.order_id, Side::from(fill.side));
                if seen.contains(&key) {
                    continue;
                }
                if fill.time == next {
                    overlap.push(key);
                }
                fills.push(Fill {
                    order: self.reference(symbol.into(), fill.order_id),
                    id: Some(fill.id.to_string()),
                    side: fill.side.into(),
                    price: fill.price,
                    qty: fill.qty,
                    cumulative: None,
                    time: Timestamp(fill.time),
                });
            }
            seen = overlap;
            start = next;
        }
        Ok(fills)
    }
}
