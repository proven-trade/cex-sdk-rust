//! Orders.

use std::fmt;

use cex_core::{
    Amendment, CancelAccepted, EquityInstrument, Error, ErrorKind, Fill, Instrument, InstrumentId,
    Lookup, MatchBasis, Order, OrderAck, OrderAmend, OrderEntry, OrderId, OrderKind, OrderQuery,
    OrderRef, OrderRequest, OrderTicket, PositionEffect, PreparedOrder, Price, Qty, Side,
    SubmitOutcome, TicketAction, TimeInForce, Timestamp, ValidationError,
};
use cex_runtime::{Failure, Priority, outcome};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{Call, Environment, Kis};
use crate::error::decode;
use crate::history::{Filter, Row};
use crate::time::Date;

const ORDER_PATH: &str = "/uapi/domestic-stock/v1/trading/order-cash";
const BUY: Call = Call {
    path: ORDER_PATH,
    live: "TTTC0012U",
    paper: Some("VTTC0012U"),
};
const SELL: Call = Call {
    path: ORDER_PATH,
    live: "TTTC0011U",
    paper: Some("VTTC0011U"),
};
const CHANGE: Call = Call {
    path: "/uapi/domestic-stock/v1/trading/order-rvsecncl",
    live: "TTTC0013U",
    paper: Some("VTTC0013U"),
};
/// How far the local clock may be ahead of the venue's before a ticket no
/// longer finds its order. Being generous only makes a result ambiguous more
/// often; overlooking an order would invite sending it twice.
const CLOCK_TOLERANCE: i64 = 60_000;
/// The history reaches back three months, which can be as short as this.
const HISTORY_DAYS: i64 = 89;

/// Where an order is executed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Exchange {
    /// Korea Exchange.
    #[default]
    Krx,
    /// Nextrade, the alternative exchange.
    Nxt,
    /// The broker chooses between both.
    Sor,
}

impl Exchange {
    fn code(self) -> &'static str {
        match self {
            Self::Krx => "KRX",
            Self::Nxt => "NXT",
            Self::Sor => "SOR",
        }
    }

    pub(crate) fn parse(code: &str) -> Option<Self> {
        [Self::Krx, Self::Nxt, Self::Sor]
            .into_iter()
            .find(|exchange| exchange.code() == code)
    }
}

/// Order options only KIS understands.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KisOptions {
    /// Where to execute the order. Paper trading supports only the KRX.
    pub exchange: Exchange,
}

/// What a change request needs besides the order number. Numbers start again
/// every day, so the date belongs to the identity of an order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Routing {
    pub(crate) date: Date,
    pub(crate) branch: String,
    /// `None` if the venue did not say.
    pub(crate) exchange: Option<Exchange>,
}

impl fmt::Display for Routing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let exchange = self.exchange.map_or("", Exchange::code);
        write!(f, "{}:{}:{exchange}", self.date, self.branch)
    }
}

impl Routing {
    fn of(order: &OrderRef) -> Result<Self, Error> {
        let parse = || {
            let mut parts = order.routing.as_deref()?.split(':');
            let routing = Self {
                date: Date::parse(parts.next()?)?,
                branch: parts.next()?.to_owned(),
                exchange: match parts.next()? {
                    "" => None,
                    code => Some(Exchange::parse(code)?),
                },
            };
            parts.next().is_none().then_some(routing)
        };
        parse().ok_or_else(|| invalid("the order reference lacks the routing value KIS needs"))
    }
}

/// Day and exchange of an order.
#[derive(Clone, Copy)]
struct Place {
    date: Date,
    exchange: Exchange,
}

/// Response to an order or change. The documentation of changes spells the
/// names in lower case.
#[derive(Deserialize)]
struct Receipt {
    output: ReceiptOutput,
}

#[derive(Deserialize)]
struct ReceiptOutput {
    #[serde(alias = "krx_fwdg_ord_orgno", rename = "KRX_FWDG_ORD_ORGNO")]
    branch: String,
    #[serde(alias = "odno", rename = "ODNO")]
    number: String,
}

fn invalid(message: &str) -> Error {
    ValidationError::Other(message.into()).into()
}

/// Pads an order number, because the venue does not promise leading zeros
/// everywhere. Returns `None` for the blank or zero it uses for "none".
pub(crate) fn order_number(text: &str) -> Option<String> {
    let digits = text.trim().trim_start_matches('0');
    (!digits.is_empty()).then(|| format!("{digits:0>10}"))
}

/// Chooses the venue's code for the kind and duration of an order.
fn division(kind: OrderKind, tif: TimeInForce, exchange: Exchange) -> Result<&'static str, Error> {
    match (kind, tif) {
        (_, TimeInForce::Gtc) => Err(Error::unsupported("KIS orders last for one day")),
        (OrderKind::Limit(_), TimeInForce::Resting | TimeInForce::Day) => Ok("00"),
        (OrderKind::Limit(_), TimeInForce::Ioc) => Ok("11"),
        (OrderKind::Limit(_), TimeInForce::Fok) => Ok("12"),
        (OrderKind::Market, TimeInForce::Ioc) => Ok("13"),
        (OrderKind::Market, TimeInForce::Fok) => Ok("14"),
        (OrderKind::Market, _) if exchange == Exchange::Nxt => Err(Error::unsupported(
            "Nextrade takes market orders only as IOC or FOK",
        )),
        (OrderKind::Market, _) => Ok("01"),
    }
}

/// Reads the code for the kind and duration.
pub(crate) fn kind(code: &str, price: Price) -> Option<OrderKind> {
    match code {
        "00" | "11" | "12" => Some(OrderKind::Limit(price)),
        "01" | "13" | "14" => Some(OrderKind::Market),
        _ => None,
    }
}

pub(crate) fn time_in_force(code: &str) -> Option<TimeInForce> {
    match code {
        "00" | "01" => Some(TimeInForce::Day),
        "11" | "13" => Some(TimeInForce::Ioc),
        "12" | "14" => Some(TimeInForce::Fok),
        _ => None,
    }
}

/// Stocks can be bought and holdings sold. Selling borrowed stock is another
/// function of the venue.
fn check_effect(side: Side, effect: PositionEffect) -> Result<(), Error> {
    match (side, effect) {
        (Side::Buy, PositionEffect::Open) | (Side::Sell, PositionEffect::Reduce) => Ok(()),
        (Side::Sell, _) => Err(Error::unsupported(
            "KIS sells only holdings; use PositionEffect::Reduce",
        )),
        (Side::Buy, _) => Err(Error::unsupported(
            "buying cannot reduce a stock position; use PositionEffect::Open",
        )),
    }
}

/// Whether a row of the history looks like the order of a ticket.
fn matches(row: &Row, ticket: &OrderTicket) -> bool {
    let TicketAction::Place {
        side,
        kind,
        qty,
        venue_kind,
    } = &ticket.action
    else {
        return false;
    };
    // Codes this adapter does not use may be another name for the same thing.
    let same_kind = match (row.kind(), venue_kind) {
        (Some(_), Some(code)) => row.division == *code,
        _ => true,
    };
    row.original.is_none()
        && row.side == *side
        && row.qty == *qty
        && same_kind
        && kind.price().is_none_or(|price| row.price == price)
        && row
            .time
            .is_none_or(|time| time.0 >= ticket.created_at.0 - CLOCK_TOLERANCE)
}

impl Kis {
    pub(crate) fn reference(&self, code: &str, number: &str, routing: &Routing) -> OrderRef {
        OrderRef {
            instrument: InstrumentId::new(self.inner.venue.clone(), code),
            order_id: OrderId::new(number),
            routing: Some(routing.to_string()),
        }
    }

    pub(crate) fn today(&self) -> Date {
        Date::of(self.now())
    }

    /// Reads the acceptance of an order or change. Without a number the order
    /// can only be found by looking it up.
    fn acknowledge(
        &self,
        body: &[u8],
        id: &InstrumentId,
        Place { date, exchange }: Place,
        division: &str,
    ) -> Result<OrderAck, Failure> {
        let receipt: Receipt = decode(body).map_err(Failure::Unknown)?;
        let number = order_number(&receipt.output.number).ok_or_else(|| {
            let message = "the response has no order number";
            Failure::Unknown(Error::new(ErrorKind::Decode, message))
        })?;
        let routing = Routing {
            date,
            branch: receipt.output.branch.trim().to_owned(),
            exchange: Some(exchange),
        };
        Ok(OrderAck {
            order: self.reference(&id.code, &number, &routing),
            client_order_id: None,
            effective_tif: time_in_force(division),
        })
    }

    /// Returns the account fields of an order body.
    fn account_body(&self) -> Result<Value, Error> {
        let account = self.account()?;
        Ok(json!({"CANO": account.number, "ACNT_PRDT_CD": account.product}))
    }

    /// Returns the code and body of a new order.
    fn order_body(
        &self,
        id: &InstrumentId,
        request: &OrderRequest<KisOptions>,
    ) -> Result<(&'static str, Value), Error> {
        check_effect(request.side, request.effect)?;
        let exchange = request.options.exchange;
        if self.inner.config.environment == Environment::Paper && exchange != Exchange::Krx {
            return Err(Error::unsupported("paper trading supports only the KRX"));
        }
        let division = division(request.kind, request.tif, exchange)?;
        let mut body = self.account_body()?;
        body["PDNO"] = self.code(id)?.into();
        body["ORD_DVSN"] = division.into();
        body["ORD_QTY"] = plain(request.qty.get()).into();
        body["ORD_UNPR"] = request
            .kind
            .price()
            .map_or("0".into(), |price| plain(price.get()))
            .into();
        body["EXCG_ID_DVSN_CD"] = exchange.code().into();
        Ok((division, body))
    }

    async fn send_order(
        &self,
        ticket: &OrderTicket,
        request: &OrderRequest<KisOptions>,
    ) -> Result<OrderAck, Failure> {
        let id = &ticket.instrument;
        let (division, body) = self.order_body(id, request).map_err(Failure::NotSent)?;
        let call = match request.side {
            Side::Buy => BUY,
            Side::Sell => SELL,
        };
        let response = self.mutate(call, Priority::Order, &body).await?;
        let place = Place {
            date: self.today(),
            exchange: request.options.exchange,
        };
        self.acknowledge(&response, id, place, division)
    }

    /// Returns the body of a change to everything that remains of an order.
    fn change_body(&self, order: &OrderRef, code: &str) -> Result<(Place, Value), Error> {
        self.code(&order.instrument)?;
        let routing = Routing::of(order)?;
        // The same number may belong to another order today.
        if routing.date != self.today() {
            return Err(invalid("the order is not from today, so it has expired"));
        }
        // At the wrong exchange the order would seem to be gone.
        let exchange = routing.exchange.ok_or_else(|| {
            invalid(
                "KIS did not say at which exchange this order is; use the reference from its \
                 acknowledgement",
            )
        })?;
        let mut body = self.account_body()?;
        body["KRX_FWDG_ORD_ORGNO"] = routing.branch.as_str().into();
        body["ORGN_ODNO"] = order.order_id.as_str().into();
        body["ORD_DVSN"] = "00".into();
        body["RVSE_CNCL_DVSN_CD"] = code.into();
        body["ORD_QTY"] = "0".into();
        body["ORD_UNPR"] = "0".into();
        body["QTY_ALL_ORD_YN"] = "Y".into();
        body["EXCG_ID_DVSN_CD"] = exchange.code().into();
        Ok((
            Place {
                date: routing.date,
                exchange,
            },
            body,
        ))
    }

    fn check_amendment(
        &self,
        instrument: &EquityInstrument,
        order: &Order,
        change: Amendment,
    ) -> Result<(Place, Value), Error> {
        if instrument.id != order.reference.instrument {
            return Err(invalid("the order belongs to another instrument"));
        }
        let resting = order.tif == Some(TimeInForce::Day);
        if !matches!(order.kind, Some(OrderKind::Limit(_))) || !resting {
            return Err(Error::unsupported(
                "only limit orders for the day can be amended",
            ));
        }
        if change.qty != order.qty {
            return Err(Error::unsupported(
                "KIS changes only the price; cancel the order to change its quantity",
            ));
        }
        if order.filled >= order.qty {
            return Err(invalid("the order is already filled"));
        }
        let rest = Qty::new(order.qty.get() - order.filled.get());
        instrument.check(&OrderKind::Limit(change.price), rest, self.now())?;
        let (place, mut body) = self.change_body(&order.reference, "01")?;
        body["ORD_QTY"] = plain(rest.get()).into();
        body["ORD_UNPR"] = plain(change.price.get()).into();
        Ok((place, body))
    }

    async fn send_cancel(&self, order: &OrderRef) -> Result<CancelAccepted, Failure> {
        let (_, body) = self.change_body(order, "02").map_err(Failure::NotSent)?;
        self.mutate(CHANGE, Priority::Cancel, &body).await?;
        Ok(CancelAccepted)
    }

    async fn send_amendment(
        &self,
        id: &InstrumentId,
        place: Place,
        body: &Value,
    ) -> Result<OrderAck, Failure> {
        let response = self.mutate(CHANGE, Priority::Order, body).await?;
        self.acknowledge(&response, id, place, "00")
    }

    /// Finds the order that a new-order ticket describes.
    async fn lookup_placed(&self, ticket: &OrderTicket) -> Result<Lookup, Error> {
        let earliest = Timestamp(ticket.created_at.0 - CLOCK_TOLERANCE);
        let filter = Filter::product(self.code(&ticket.instrument)?);
        let days = (Date::of(earliest), self.today());
        let rows = self.history(days, filter, Priority::Order).await?;
        let candidates = rows.iter().filter(|row| matches(row, ticket));
        let mut orders: Vec<_> = candidates
            .map(|row| self.order_from(rows.latest(row), &rows))
            .collect();
        Ok(match orders.len() {
            0 => Lookup::NotFound,
            1 => Lookup::Found {
                order: orders.remove(0),
                matched: MatchBasis::Attributes,
            },
            _ => Lookup::Ambiguous(orders),
        })
    }

    /// Finds what became of a known order.
    async fn lookup_changed(&self, order: &OrderRef) -> Result<Lookup, Error> {
        let date = Routing::of(order)?.date;
        let filter = Filter::product(self.code(&order.instrument)?);
        let rows = self.history((date, date), filter, Priority::Order).await?;
        let number = order_number(order.order_id.as_str());
        Ok(match rows.find(number.as_deref()) {
            Some(row) => Lookup::Found {
                order: self.order_from(rows.latest(row), &rows),
                matched: MatchBasis::ExactId,
            },
            None => Lookup::NotFound,
        })
    }
}

/// Formats without trailing zeros, which the venue might not accept.
fn plain(value: Decimal) -> String {
    value.normalize().to_string()
}

impl OrderEntry for Kis {
    /// Validates an order without sending it.
    ///
    /// KIS has no client order identifiers. When the outcome of a submission
    /// is unknown, [`OrderEntry::lookup`] can only compare instrument, side,
    /// price, quantity and time, so identical orders are reported as
    /// [`Lookup::Ambiguous`].
    fn prepare(
        &self,
        instrument: &EquityInstrument,
        request: OrderRequest<KisOptions>,
    ) -> Result<PreparedOrder<KisOptions>, Error> {
        let now = self.now();
        instrument.check(&request.kind, request.qty, now)?;
        let (division, _) = self.order_body(&instrument.id, &request)?;
        let ticket = OrderTicket {
            instrument: instrument.id.clone(),
            action: TicketAction::Place {
                side: request.side,
                kind: request.kind,
                qty: request.qty,
                venue_kind: Some(division.into()),
            },
            client_order_id: None,
            created_at: now,
        };
        Ok(PreparedOrder::new(ticket, request))
    }

    async fn submit(&self, order: PreparedOrder<KisOptions>) -> SubmitOutcome<OrderAck> {
        let (ticket, request) = order.into_parts();
        let result = self.send_order(&ticket, &request).await;
        outcome(result, ticket)
    }

    async fn cancel(&self, order: &OrderRef) -> SubmitOutcome<CancelAccepted> {
        let ticket = OrderTicket::cancel(order, self.now());
        outcome(self.send_cancel(order).await, ticket)
    }

    async fn lookup(&self, ticket: &OrderTicket) -> Result<Lookup, Error> {
        match &ticket.action {
            TicketAction::Place { .. } => self.lookup_placed(ticket).await,
            TicketAction::Amend { order, .. } | TicketAction::Cancel(order) => {
                self.lookup_changed(order).await
            }
        }
    }
}

impl OrderAmend for Kis {
    /// Changes the price of everything that remains. KIS issues a new order
    /// number, and cannot change the quantity without splitting the order.
    async fn amend(
        &self,
        instrument: &EquityInstrument,
        order: &Order,
        change: Amendment,
    ) -> SubmitOutcome<OrderAck> {
        let (place, body) = match self.check_amendment(instrument, order, change) {
            Ok(checked) => checked,
            Err(error) => return SubmitOutcome::NotSent(error),
        };
        let ticket = OrderTicket::amend(&order.reference, change, self.now());
        let result = self.send_amendment(&instrument.id, place, &body).await;
        outcome(result, ticket)
    }
}

impl OrderQuery for Kis {
    async fn order(&self, order: &OrderRef) -> Result<Order, Error> {
        let date = Routing::of(order)?.date;
        let code = self.code(&order.instrument)?;
        let missing = || Error::new(ErrorKind::NotFound, "the venue does not list this order");
        let number = order_number(order.order_id.as_str()).ok_or_else(missing)?;
        let days = (date, date);
        let filter = Filter {
            number: &number,
            ..Filter::product(code)
        };
        let mut rows = self.history(days, filter, Priority::Order).await?;
        let row = rows.find(Some(&number)).ok_or_else(missing)?;
        if row.may_be_replaced() {
            // Only the other orders of the day tell what took over.
            let filter = Filter::product(code);
            rows = self.history(days, filter, Priority::Order).await?;
        }
        let row = rows.find(Some(&number)).ok_or_else(missing)?;
        Ok(self.order_from(row, &rows))
    }

    async fn open_orders(&self, id: Option<&InstrumentId>) -> Result<Vec<Order>, Error> {
        let code = id.map_or(Ok(""), |id| self.code(id))?;
        let today = self.today();
        let filter = Filter {
            filled: "02",
            ..Filter::product(code)
        };
        let rows = self
            .history((today, today), filter, Priority::Query)
            .await?;
        let open = rows.iter().filter(|row| row.rests(today));
        Ok(open.map(|row| self.order_from(row, &rows)).collect())
    }

    /// Fetches what was filled, as one entry per order with the average price,
    /// because KIS does not list single executions. Orders placed earlier on
    /// the first day are included, since it is unknown when they were filled.
    /// Single executions come from [`cex_core::OrderEvents`]. The history
    /// reaches back 89 days.
    async fn fills(&self, id: &InstrumentId, since: Timestamp) -> Result<Vec<Fill>, Error> {
        let (first, today) = (Date::of(since), self.today());
        if first < today.plus(-HISTORY_DAYS) {
            return Err(Error::unsupported("the history reaches back 89 days"));
        }
        let filter = Filter {
            filled: "01",
            ..Filter::product(self.code(id)?)
        };
        let rows = self
            .history((first, today), filter, Priority::Query)
            .await?;
        let filled = rows.iter().filter(|row| row.filled > Qty::ZERO);
        filled
            .map(|row| {
                let missing = |what| Error::new(ErrorKind::Decode, format!("a fill has no {what}"));
                Ok(Fill {
                    order: self.reference(&row.code, &row.number, &row.routing),
                    id: None,
                    side: row.side,
                    price: row.average.ok_or_else(|| missing("price"))?,
                    qty: row.filled,
                    cumulative: Some(row.filled),
                    time: row.time.ok_or_else(|| missing("time"))?,
                })
            })
            .collect()
    }
}
