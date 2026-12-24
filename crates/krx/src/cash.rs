//! Day orders at cash equity brokers with numeric order references and a
//! current-day history. No history is carried over to a new trading date.

use crate::token::Issuer;
use crate::{
    Date, check_amendment, check_effect,
    history::{Change, Row, Rows},
    rest::Session,
    wire::invalid,
};
use cex_core::*;
use cex_runtime::{Failure, Priority, outcome};

/// Normalized instructions for the broker's request encoder.
pub enum Instruction {
    /// Place an order.
    Place(Side, Option<u64>),
    /// Cancel the unfilled balance of an order.
    Cancel(u64),
    /// Reprice the unfilled balance of an order.
    Amend(u64, u64),
}
impl Instruction {
    /// Cancellations take priority over other requests.
    pub fn priority(&self) -> Priority {
        match self {
            Self::Cancel(_) => Priority::Cancel,
            _ => Priority::Order,
        }
    }
}

/// Decodes one full day of KRX activity. Filter by symbol before matching
/// attributes or following a replacement.
pub trait Broker: Venue<Instrument = EquityInstrument, OrderOptions = ()> {
    /// Broker HTTP session.
    fn session(&self) -> &Session;
    /// Current-day KRX orders and changes, including completed orders.
    fn history(
        &self,
        id: &InstrumentId,
        date: Date,
    ) -> impl Future<Output = Result<Vec<Row>, Error>> + Send;
    /// Sends one transaction, returning the assigned number.
    fn send(
        &self,
        id: &InstrumentId,
        day: Date,
        qty: u64,
        action: Instruction,
    ) -> impl Future<Output = Result<u64, Failure>> + Send;
}

fn validation() -> Error {
    Error::new(ErrorKind::Validation, "invalid or stale domestic order")
}
fn integer(value: rust_decimal::Decimal) -> Result<u64, Error> {
    if value.fract().is_zero() && value.is_sign_positive() && !value.is_zero() {
        return value.try_into().map_err(|_| validation());
    }
    Err(validation())
}

fn today(client: &impl Broker) -> Date {
    Date::of(client.session().time())
}

/// Reference for the day a number was assigned. The app key fingerprint keeps
/// a second account's order with the same number out of reach.
pub fn reference(session: &Session, id: &InstrumentId, day: Date, number: u64) -> OrderRef {
    OrderRef {
        instrument: id.clone(),
        order_id: OrderId::new(number.to_string()),
        routing: Some(format!("{}-{day}", session.tokens().name())),
    }
}

fn verify(client: &impl Broker, order: &OrderRef) -> Result<u64, Error> {
    client.session().check(&order.instrument)?;
    let number = order
        .order_id
        .as_str()
        .parse::<u64>()
        .map_err(|_| validation())?;
    if number == 0
        || *order != reference(client.session(), &order.instrument, today(client), number)
    {
        return Err(validation());
    }
    Ok(number)
}

fn check(request: &OrderRequest<()>) -> Result<(u64, Option<u64>), Error> {
    check_effect(request.side, request.effect)?;
    if !matches!(request.tif, TimeInForce::Day | TimeInForce::Resting) {
        return Err(Error::unsupported("only regular day orders are supported"));
    }
    Ok((
        integer(request.qty.get())?,
        request.kind.price().map(|p| integer(p.get())).transpose()?,
    ))
}

/// Checks effect, quantity, tick and price limits.
pub fn prepare(
    client: &impl Broker,
    p: &EquityInstrument,
    request: OrderRequest<()>,
) -> Result<PreparedOrder<()>, Error> {
    client.session().check(&p.id)?;
    let now = client.session().time();
    p.check(&request.kind, request.qty, now)?;
    check(&request)?;
    let ticket = OrderTicket {
        instrument: p.id.clone(),
        client_order_id: None,
        created_at: now,
        action: TicketAction::Place {
            side: request.side,
            kind: request.kind,
            qty: request.qty,
            venue_kind: None,
        },
    };
    Ok(PreparedOrder::new(ticket, request).scoped(client.session().tokens().name()))
}

async fn send(
    client: &impl Broker,
    ticket: &OrderTicket,
    qty: u64,
    action: Instruction,
) -> Result<OrderAck, Failure> {
    let day = Date::of(ticket.created_at);
    if day != today(client) {
        return Err(Failure::NotSent(validation()));
    }
    let original = match action {
        Instruction::Place(..) => None,
        Instruction::Amend(n, _) | Instruction::Cancel(n) => Some(n),
    };
    let number = client.send(&ticket.instrument, day, qty, action).await?;
    if number == 0 || Some(number) == original {
        return Err(Failure::Unknown(invalid()));
    }
    Ok(OrderAck {
        order: reference(client.session(), &ticket.instrument, day, number),
        client_order_id: None,
        effective_tif: Some(TimeInForce::Day),
    })
}

/// Consumes an order once. A prepared order must still match its ticket.
pub async fn submit(client: &impl Broker, prepared: PreparedOrder<()>) -> SubmitOutcome<OrderAck> {
    if !prepared.belongs_to(client.session().tokens().name()) {
        return SubmitOutcome::NotSent(validation());
    }
    let (ticket, request) = prepared.into_parts();
    let result = async {
        client
            .session()
            .check(&ticket.instrument)
            .map_err(Failure::NotSent)?;
        let (qty, price) = check(&request).map_err(Failure::NotSent)?;
        let expected = TicketAction::Place {
            side: request.side,
            kind: request.kind,
            qty: request.qty,
            venue_kind: None,
        };
        if ticket.action != expected || ticket.client_order_id.is_some() {
            return Err(Failure::NotSent(validation()));
        }
        send(
            client,
            &ticket,
            qty,
            Instruction::Place(request.side, price),
        )
        .await
    }
    .await;
    outcome(result, ticket)
}

async fn read(client: &impl Broker, id: &InstrumentId) -> Result<Rows, Error> {
    client.session().check(id)?;
    let day = today(client);
    let mut rows = client.history(id, day).await?;
    if today(client) != day {
        return Err(validation());
    }
    // A change row must never be mistaken for a second independent order.
    let mut numbers = std::collections::HashSet::new();
    for row in &rows {
        if row.reference.instrument != *id
            || row.date != day
            || row.number == "0"
            || row.original.as_ref() == Some(&row.number)
            || !numbers.insert(row.number.clone())
            || row.qty < Qty::ZERO
            || row.filled < Qty::ZERO
            || row.rest < Qty::ZERO
            || row.rest > row.qty
            || row.filled > row.qty
            || row.rest.get() > row.qty.get() - row.filled.get()
        {
            return Err(invalid());
        }
    }
    rows.sort_by_key(|r| r.number.parse::<u64>().unwrap_or_default());
    Ok(Rows::new(rows, day))
}

/// Reads exactly the requested order (including a replacement reference).
pub async fn order(client: &impl Broker, order: &OrderRef) -> Result<Order, Error> {
    verify(client, order)?;
    let rows = read(client, &order.instrument).await?;
    let row = rows
        .find(Some(order.order_id.as_str()))
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "order unavailable"))?;
    Ok(rows.order(row))
}

/// Current open orders for a single instrument.
pub async fn open(client: &impl Broker, id: &InstrumentId) -> Result<Vec<Order>, Error> {
    let rows = read(client, id).await?;
    Ok(rows
        .iter()
        .filter(|r| r.rests(today(client)))
        .map(|r| rows.order(r))
        .collect())
}

/// Resolves a lost response using today's history.
pub async fn lookup(client: &impl Broker, ticket: &OrderTicket) -> Result<Lookup, Error> {
    if Date::of(ticket.created_at) != today(client) {
        return Err(Error::unsupported("only current-day history is available"));
    }
    let number = match &ticket.action {
        TicketAction::Place { .. } => None,
        TicketAction::Cancel(order) | TicketAction::Amend { order, .. } => {
            if order.instrument != ticket.instrument {
                return Err(validation());
            }
            verify(client, order)?;
            Some(order.order_id.as_str())
        }
    };
    let rows = read(client, &ticket.instrument).await?;
    Ok(if number.is_some() {
        rows.lookup_number(number)
    } else {
        rows.lookup(ticket)
    })
}

async fn remaining(client: &impl Broker, order: &OrderRef) -> Result<(u64, u64), Error> {
    let number = verify(client, order)?;
    let rows = read(client, &order.instrument).await?;
    let row = rows
        .find(Some(order.order_id.as_str()))
        .filter(|r| r.rests(today(client)) && r.change != Change::Unclear)
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "no open balance on this order"))?;
    Ok((number, integer(row.rest.get())?))
}

/// Checks the current remaining quantity and cancels it once.
pub async fn cancel(client: &impl Broker, order: &OrderRef) -> SubmitOutcome<CancelAccepted> {
    let ticket = OrderTicket::cancel(order, client.session().time());
    let result = async {
        let (number, qty) = remaining(client, order).await.map_err(Failure::NotSent)?;
        send(client, &ticket, qty, Instruction::Cancel(number)).await?;
        Ok(CancelAccepted)
    }
    .await;
    outcome(result, ticket)
}

/// Reprices only the unfilled portion. A stale view of the quantity must be
/// refreshed, never used to start a second order.
pub async fn amend(
    client: &impl Broker,
    p: &EquityInstrument,
    order: &Order,
    change: Amendment,
) -> SubmitOutcome<OrderAck> {
    let ticket = OrderTicket::amend(&order.reference, change, client.session().time());
    let result = async {
        if order.filled < Qty::ZERO || order.qty <= Qty::ZERO {
            return Err(Failure::NotSent(validation()));
        }
        let rest =
            check_amendment(p, order, change, ticket.created_at).map_err(Failure::NotSent)?;
        let price = integer(change.price.get()).map_err(Failure::NotSent)?;
        let (number, qty) = remaining(client, &order.reference)
            .await
            .map_err(Failure::NotSent)?;
        if integer(rest.get()).map_err(Failure::NotSent)? != qty {
            return Err(Failure::NotSent(validation()));
        }
        send(client, &ticket, qty, Instruction::Amend(number, price)).await
    }
    .await;
    outcome(result, ticket)
}
