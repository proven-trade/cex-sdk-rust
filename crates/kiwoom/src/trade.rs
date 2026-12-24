//! Orders.

use std::fmt;

use cex_core::{
    Amendment, CancelAccepted, EquityInstrument, Error, ErrorKind, Fill, Instrument, InstrumentId,
    Lookup, Order, OrderAck, OrderAmend, OrderEntry, OrderId, OrderKind, OrderQuery, OrderRef,
    OrderRequest, OrderTicket, PreparedOrder, Qty, Side, SubmitOutcome, TicketAction, TimeInForce,
    Timestamp, ValidationError,
};
use cex_krx::history::earliest_day;
use cex_krx::token::Issuer;
use cex_krx::wire::{decode, plain};
use cex_krx::{Date, Exchange, check_amendment, check_effect};
use cex_runtime::{Failure, Priority, outcome};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{Call, Environment, Kiwoom};
use crate::history::{Filter, Which};
use crate::wire::unexpected;

const PATH: &str = "/api/dostk/ordr";
const BUY: Call = Call::new(PATH, "kt10000", 5);
const SELL: Call = Call::new(PATH, "kt10001", 5);
const AMEND: Call = Call::new(PATH, "kt10002", 5);
const CANCEL: Call = Call::new(PATH, "kt10003", 5);
/// Digits of an order number.
const DIGITS: usize = 7;
/// Longest history of fills. Every day takes a request, of which the venue
/// answers one per second.
const HISTORY_DAYS: i64 = 31;

/// Order options only Kiwoom understands.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KiwoomOptions {
    /// Where to execute the order. Paper trading supports only the KRX.
    pub exchange: Exchange,
}

/// What a change request needs besides the order number. Numbers start again
/// every day, so the date belongs to the identity of an order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Routing {
    pub(crate) date: Date,
    /// `None` if the venue did not say.
    pub(crate) exchange: Option<Exchange>,
}

impl fmt::Display for Routing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let exchange = self.exchange.map_or("", Exchange::code);
        write!(f, "{}:{exchange}", self.date)
    }
}

impl Routing {
    fn of(order: &OrderRef) -> Result<Self, Error> {
        let parse = || {
            let (date, exchange) = order.routing.as_deref()?.split_once(':')?;
            Some(Self {
                date: Date::parse(date)?,
                exchange: match exchange {
                    "" => None,
                    code => Some(Exchange::parse(code)?),
                },
            })
        };
        parse().ok_or_else(|| invalid("the order reference lacks the routing value Kiwoom needs"))
    }
}

fn invalid(message: &str) -> Error {
    ValidationError::Other(message.into()).into()
}

pub(crate) fn order_number(text: &str) -> Option<String> {
    cex_krx::wire::order_number(text, DIGITS)
}

/// Kind and duration of an order. Requests use the code, the history shows the
/// name.
#[derive(Clone, Copy)]
pub(crate) struct Kind {
    pub(crate) code: &'static str,
    name: &'static str,
    pub(crate) market: bool,
    pub(crate) tif: TimeInForce,
}

const fn kind(code: &'static str, name: &'static str, market: bool, tif: TimeInForce) -> Kind {
    Kind {
        code,
        name,
        market,
        tif,
    }
}

const KINDS: [Kind; 6] = [
    kind("0", "보통", false, TimeInForce::Day),
    kind("3", "시장가", true, TimeInForce::Day),
    kind("10", "보통(IOC)", false, TimeInForce::Ioc),
    kind("13", "시장가(IOC)", true, TimeInForce::Ioc),
    kind("20", "보통(FOK)", false, TimeInForce::Fok),
    kind("23", "시장가(FOK)", true, TimeInForce::Fok),
];

impl Kind {
    /// Finds a kind by the name in the history.
    pub(crate) fn named(name: &str) -> Option<Self> {
        KINDS.into_iter().find(|kind| kind.name == name)
    }

    /// Chooses the kind for an order.
    fn of(order: OrderKind, tif: TimeInForce, exchange: Exchange) -> Result<Self, Error> {
        let market = matches!(order, OrderKind::Market);
        let tif = match tif {
            TimeInForce::Gtc => {
                return Err(Error::unsupported("Kiwoom orders last for one day"));
            }
            TimeInForce::Ioc | TimeInForce::Fok => tif,
            TimeInForce::Resting | TimeInForce::Day => TimeInForce::Day,
        };
        if market && tif == TimeInForce::Day && exchange == Exchange::Nxt {
            return Err(Error::unsupported(
                "Nextrade takes market orders only as IOC or FOK",
            ));
        }
        let mut kinds = KINDS.into_iter();
        let found = kinds.find(|kind| kind.market == market && kind.tif == tif);
        found.ok_or_else(|| Error::unsupported("this kind of order is not available"))
    }
}

/// Response to an order or change.
#[derive(Deserialize)]
struct Receipt {
    ord_no: String,
}

impl Kiwoom {
    pub(crate) fn reference(&self, code: &str, number: &str, routing: Routing) -> OrderRef {
        OrderRef {
            instrument: InstrumentId::new(self.inner.venue.clone(), code),
            order_id: OrderId::new(number),
            routing: Some(routing.to_string()),
        }
    }

    /// Reads the acceptance of an order or change. Without a number the order
    /// can only be found by looking it up.
    fn acknowledge(
        &self,
        body: &[u8],
        id: &InstrumentId,
        routing: Routing,
        tif: TimeInForce,
    ) -> Result<OrderAck, Failure> {
        let receipt: Receipt = decode(body).map_err(Failure::Unknown)?;
        let number = order_number(&receipt.ord_no)
            .ok_or_else(|| Failure::Unknown(unexpected("order number")))?;
        Ok(OrderAck {
            order: self.reference(&id.code, &number, routing),
            client_order_id: None,
            effective_tif: Some(tif),
        })
    }

    /// Returns the kind and body of a new order.
    fn order_body(
        &self,
        id: &InstrumentId,
        request: &OrderRequest<KiwoomOptions>,
    ) -> Result<(Kind, Value), Error> {
        check_effect(request.side, request.effect)?;
        let exchange = request.options.exchange;
        if self.inner.config.environment == Environment::Paper && exchange != Exchange::Krx {
            return Err(Error::unsupported("paper trading supports only the KRX"));
        }
        let kind = Kind::of(request.kind, request.tif, exchange)?;
        let price = request.kind.price().map(|price| plain(price.get()));
        let body = json!({
            "dmst_stex_tp": exchange.code(),
            "stk_cd": self.code(id)?,
            "ord_qty": plain(request.qty.get()),
            "ord_uv": price.unwrap_or_default(),
            "trde_tp": kind.code,
            "cond_uv": "",
        });
        Ok((kind, body))
    }

    async fn send_order(
        &self,
        ticket: &OrderTicket,
        request: &OrderRequest<KiwoomOptions>,
    ) -> Result<OrderAck, Failure> {
        let id = &ticket.instrument;
        let (kind, body) = self.order_body(id, request).map_err(Failure::NotSent)?;
        let call = match request.side {
            Side::Buy => BUY,
            Side::Sell => SELL,
        };
        let response = self.mutate(call, Priority::Order, &body).await?;
        let routing = Routing {
            date: self.today(),
            exchange: Some(request.options.exchange),
        };
        self.acknowledge(&response, id, routing, kind.tif)
    }

    /// Returns what all changes of an order have in common.
    fn change_body(&self, order: &OrderRef) -> Result<(Routing, Value), Error> {
        let code = self.code(&order.instrument)?;
        let routing = Routing::of(order)?;
        // The same number may belong to another order today.
        if routing.date != self.today() {
            return Err(invalid("the order is not from today, so it has expired"));
        }
        // At the wrong exchange the order would seem to be gone.
        let exchange = routing.exchange.ok_or_else(|| {
            invalid(
                "Kiwoom did not say at which exchange this order is; use the reference from its \
                 acknowledgement",
            )
        })?;
        let body = json!({
            "dmst_stex_tp": exchange.code(),
            "orig_ord_no": order.order_id.as_str(),
            "stk_cd": code,
        });
        Ok((routing, body))
    }

    fn amend_body(
        &self,
        instrument: &EquityInstrument,
        order: &Order,
        change: Amendment,
    ) -> Result<(Routing, Value), Error> {
        check_amendment(instrument, order, change, self.now())?;
        let (routing, mut body) = self.change_body(&order.reference)?;
        // Everything that remains, even if more has traded meanwhile.
        body["mdfy_qty"] = "0".into();
        body["mdfy_uv"] = plain(change.price.get()).into();
        body["mdfy_cond_uv"] = "".into();
        Ok((routing, body))
    }

    async fn send_amendment(
        &self,
        id: &InstrumentId,
        routing: Routing,
        body: &Value,
    ) -> Result<OrderAck, Failure> {
        let response = self.mutate(AMEND, Priority::Order, body).await?;
        self.acknowledge(&response, id, routing, TimeInForce::Day)
    }

    async fn send_cancel(&self, order: &OrderRef) -> Result<CancelAccepted, Failure> {
        let (_, mut body) = self.change_body(order).map_err(Failure::NotSent)?;
        body["cncl_qty"] = "0".into();
        self.mutate(CANCEL, Priority::Cancel, &body).await?;
        Ok(CancelAccepted)
    }

    /// Finds the order that a new-order ticket describes.
    async fn lookup_placed(&self, ticket: &OrderTicket) -> Result<Lookup, Error> {
        let filter = Filter::product(self.code(&ticket.instrument)?);
        let days = (earliest_day(ticket), self.today());
        let rows = self.history(self.deadline(), days, filter, Priority::Order);
        Ok(rows.await?.lookup(ticket))
    }

    /// Finds what became of a known order.
    async fn lookup_changed(&self, order: &OrderRef) -> Result<Lookup, Error> {
        let date = Routing::of(order)?.date;
        let filter = Filter::product(self.code(&order.instrument)?);
        let rows = self.history(self.deadline(), (date, date), filter, Priority::Order);
        let number = order_number(order.order_id.as_str());
        Ok(rows.await?.lookup_number(number.as_deref()))
    }

    /// Fetches the current state of an order.
    pub(crate) async fn fetch_order(
        &self,
        order: &OrderRef,
        priority: Priority,
    ) -> Result<Order, Error> {
        let date = Routing::of(order)?.date;
        let code = self.code(&order.instrument)?;
        let missing = || Error::new(ErrorKind::NotFound, "the venue does not list this order");
        let number = order_number(order.order_id.as_str()).ok_or_else(missing)?;
        // Amendments and cancellations have later numbers, so this includes
        // them.
        let filter = Filter {
            from: &number,
            ..Filter::product(code)
        };
        let days = (date, date);
        let rows = self.history(self.deadline(), days, filter, priority);
        let mut rows = rows.await?;
        if rows.find(Some(&number)).is_none() {
            // In case the list starts after that number.
            let filter = Filter::product(code);
            let all = self.history(self.deadline(), days, filter, priority);
            rows = all.await?;
        }
        let row = rows.find(Some(&number)).ok_or_else(missing)?;
        Ok(rows.order(row))
    }
}

impl OrderEntry for Kiwoom {
    /// Validates an order without sending it.
    ///
    /// Kiwoom has no client order identifiers. When the outcome of a submission
    /// is unknown, [`OrderEntry::lookup`] can only compare instrument, side,
    /// price, quantity and time, so identical orders are reported as
    /// [`Lookup::Ambiguous`].
    ///
    /// Kiwoom does not document how it reports that an order was refused, for
    /// example for lack of money. Such answers are `Unknown` as well.
    fn prepare(
        &self,
        instrument: &EquityInstrument,
        request: OrderRequest<KiwoomOptions>,
    ) -> Result<PreparedOrder<KiwoomOptions>, Error> {
        let now = self.now();
        instrument.check(&request.kind, request.qty, now)?;
        let (kind, _) = self.order_body(&instrument.id, &request)?;
        let ticket = OrderTicket {
            instrument: instrument.id.clone(),
            action: TicketAction::Place {
                side: request.side,
                kind: request.kind,
                qty: request.qty,
                // The history might not show that an order was IOC or FOK.
                venue_kind: (kind.tif == TimeInForce::Day).then(|| kind.code.into()),
            },
            client_order_id: None,
            created_at: now,
        };
        Ok(PreparedOrder::new(ticket, request))
    }

    async fn submit(&self, order: PreparedOrder<KiwoomOptions>) -> SubmitOutcome<OrderAck> {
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

impl OrderAmend for Kiwoom {
    /// Changes the price of everything that remains. Kiwoom issues a new order
    /// number, and cannot change the quantity without splitting the order.
    async fn amend(
        &self,
        instrument: &EquityInstrument,
        order: &Order,
        change: Amendment,
    ) -> SubmitOutcome<OrderAck> {
        let (routing, body) = match self.amend_body(instrument, order, change) {
            Ok(checked) => checked,
            Err(error) => return SubmitOutcome::NotSent(error),
        };
        let ticket = OrderTicket::amend(&order.reference, change, self.now());
        let result = self.send_amendment(&instrument.id, routing, &body).await;
        outcome(result, ticket)
    }
}

impl OrderQuery for Kiwoom {
    async fn order(&self, order: &OrderRef) -> Result<Order, Error> {
        self.fetch_order(order, Priority::Order).await
    }

    async fn open_orders(&self, id: Option<&InstrumentId>) -> Result<Vec<Order>, Error> {
        let today = self.today();
        let filter = Filter {
            which: Which::Open,
            ..Filter::product(id.map_or(Ok(""), |id| self.code(id))?)
        };
        let rows = self.history(self.deadline(), (today, today), filter, Priority::Query);
        let rows = rows.await?;
        let open = rows.iter().filter(|row| row.rests(today));
        Ok(open.map(|row| rows.order(row)).collect())
    }

    /// Fetches what was filled, as one entry per order with the average price
    /// and the time of the order.
    /// Orders placed earlier on the first day are included, since it is unknown
    /// when they were filled. Single executions come from
    /// [`cex_core::OrderEvents`].
    ///
    /// Every weekday takes a request, and Kiwoom answers one per second. More
    /// than a few days need a longer time limit in the settings, and more than
    /// 31 days are refused.
    async fn fills(&self, id: &InstrumentId, since: Timestamp) -> Result<Vec<Fill>, Error> {
        let (first, today) = (Date::of(since), self.today());
        if first < today.plus(-HISTORY_DAYS) {
            return Err(Error::unsupported("fills are available for 31 days"));
        }
        let filter = Filter {
            which: Which::Filled,
            ..Filter::product(self.code(id)?)
        };
        let rows = self.history(self.deadline(), (first, today), filter, Priority::Query);
        let rows = rows.await?;
        let filled = rows.iter().filter(|row| row.filled > Qty::ZERO);
        filled
            .map(|row| {
                Ok(Fill {
                    order: row.reference.clone(),
                    id: None,
                    side: row.side,
                    price: row.average.ok_or_else(|| unexpected("fill price"))?,
                    qty: row.filled,
                    cumulative: Some(row.filled),
                    time: row.time.ok_or_else(|| unexpected("fill time"))?,
                })
            })
            .collect()
    }
}
