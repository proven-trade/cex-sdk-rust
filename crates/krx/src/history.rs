//! The order history of a broker, its only source for the state of an order.
//!
//! Orders last for one day. An amendment or cancellation is a row of its own
//! that names the order it changes.

use cex_core::{
    Lookup, MatchBasis, Order, OrderKind, OrderRef, OrderStatus, OrderTicket, PositionEffect,
    Price, Qty, Side, TicketAction, TimeInForce, Timestamp,
};

use crate::time::Date;

/// How far the local clock may be ahead of the venue's before a ticket no
/// longer finds its order. Being generous only makes a result ambiguous more
/// often; overlooking an order would invite sending it twice.
const CLOCK_TOLERANCE: i64 = 60_000;

/// How a row relates to its original order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    /// It is an order of its own.
    None,
    /// It took over from the original order.
    Amends,
    /// It ended the original order or a part of it.
    Cancels,
    /// The venue does not document how it marks changes, and this row shows no
    /// sign that is known.
    Unclear,
}

impl Change {
    /// Reads the venue's description of a row that has an original order.
    /// `active` rows rest on the book or have traded, which a cancellation
    /// cannot.
    pub fn read(description: &str, active: bool) -> Self {
        let description = description.to_uppercase();
        if description.contains("취소") || description.contains("CANCEL") {
            Self::Cancels
        } else if description.contains("정정") || active {
            Self::Amends
        } else {
            Self::Unclear
        }
    }
}

/// One order, amendment or cancellation.
#[derive(Clone, Debug)]
pub struct Row {
    /// Order number, always with the same number of digits.
    pub number: String,
    /// Day of the order. Numbers start again every day.
    pub date: Date,
    /// How the caller refers to this order.
    pub reference: OrderRef,
    /// Number of the order that this one changes.
    pub original: Option<String>,
    /// What it does to the original order.
    pub change: Change,
    /// Buy or sell.
    pub side: Side,
    /// Price type, if this library knows it.
    pub kind: Option<OrderKind>,
    /// Duration, if this library knows it.
    pub tif: Option<TimeInForce>,
    /// The venue's own code for type and duration.
    pub venue_kind: String,
    /// Limit price.
    pub price: Price,
    /// Average price of what has traded.
    pub average: Option<Price>,
    /// Ordered quantity.
    pub qty: Qty,
    /// Traded quantity.
    pub filled: Qty,
    /// Canceled quantity, if the row shows it.
    pub canceled: Qty,
    /// Refused quantity.
    pub rejected: Qty,
    /// What is still on the book.
    pub rest: Qty,
    /// When the order was accepted.
    pub time: Option<Timestamp>,
}

impl Row {
    /// Whether something of the order is still on the book.
    pub fn rests(&self, today: Date) -> bool {
        self.rest > Qty::ZERO && self.date == today && self.change != Change::Cancels
    }

    fn is_filled(&self) -> bool {
        self.qty > Qty::ZERO && self.filled >= self.qty
    }

    fn is_rejected(&self) -> bool {
        self.rejected > Qty::ZERO && self.rest == Qty::ZERO && self.filled == Qty::ZERO
    }

    /// Whether the rest was dropped right away by design.
    fn is_immediate(&self) -> bool {
        matches!(self.tif, Some(TimeInForce::Ioc | TimeInForce::Fok))
    }

    /// Whether the order ended in a way that an amendment could explain.
    pub fn may_be_replaced(&self) -> bool {
        self.rest == Qty::ZERO
            && !self.is_filled()
            && !self.is_rejected()
            && !self.is_immediate()
            && self.change != Change::Cancels
    }

    /// Whether this looks like the order of a ticket.
    fn matches(&self, ticket: &OrderTicket) -> bool {
        let TicketAction::Place {
            side,
            kind,
            qty,
            venue_kind,
        } = &ticket.action
        else {
            return false;
        };
        // Codes the adapter does not use may be another name for the same
        // thing.
        let is_market = |kind: OrderKind| matches!(kind, OrderKind::Market);
        let same_kind = self.kind.is_none_or(|own| {
            let same_code = venue_kind
                .as_ref()
                .is_none_or(|code| self.venue_kind == *code);
            is_market(own) == is_market(*kind) && same_code
        });
        self.original.is_none()
            && self.side == *side
            && self.qty == *qty
            && same_kind
            && kind.price().is_none_or(|price| self.price == price)
            && self.time.is_none_or(|time| time >= earliest_time(ticket))
    }
}

fn earliest_time(ticket: &OrderTicket) -> Timestamp {
    Timestamp(ticket.created_at.0.saturating_sub(CLOCK_TOLERANCE))
}

/// Returns the first day on which the order of a ticket can be.
pub fn earliest_day(ticket: &OrderTicket) -> Date {
    Date::of(earliest_time(ticket))
}

/// Orders of some days, oldest first.
#[derive(Debug)]
pub struct Rows {
    rows: Vec<Row>,
    today: Date,
}

impl Rows {
    /// Takes the rows of a history, oldest first.
    pub fn new(rows: Vec<Row>, today: Date) -> Self {
        Self { rows, today }
    }

    /// Goes through the rows, oldest first.
    pub fn iter(&self) -> std::slice::Iter<'_, Row> {
        self.rows.iter()
    }

    /// Finds an order by its number. Use this only for the rows of one day.
    pub fn find(&self, number: Option<&str>) -> Option<&Row> {
        self.iter().find(|row| Some(row.number.as_str()) == number)
    }

    fn changes<'a>(&'a self, row: &'a Row) -> impl Iterator<Item = &'a Row> {
        self.iter().filter(|other| {
            other.date == row.date
                && other.original.as_ref() == Some(&row.number)
                && other.number != row.number
                && !other.is_rejected()
        })
    }

    /// Whether a change certainly replaced its original order.
    fn amends(&self, row: &Row) -> bool {
        match row.change {
            Change::Amends => true,
            // Only an order can be changed itself, not a cancellation.
            Change::Unclear => self.iter().any(|other| {
                other.date == row.date && other.original.as_ref() == Some(&row.number)
            }),
            Change::None | Change::Cancels => false,
        }
    }

    /// Returns the amendment that took over from an order.
    fn successor<'a>(&'a self, row: &'a Row) -> Option<&'a Row> {
        self.changes(row)
            .filter(|other| self.amends(other))
            .max_by_key(|row| &row.number)
            .filter(|_| row.may_be_replaced())
    }

    /// Follows amendments to the order that is alive now.
    fn latest<'a>(&'a self, mut row: &'a Row) -> &'a Row {
        for _ in 0..self.rows.len() {
            match self.successor(row) {
                Some(next) => row = next,
                None => break,
            }
        }
        row
    }

    fn status(&self, row: &Row) -> OrderStatus {
        let canceled = || {
            let mut changes = self.changes(row);
            row.canceled > Qty::ZERO || changes.any(|other| other.change == Change::Cancels)
        };
        if row.is_filled() {
            OrderStatus::Filled
        } else if row.is_rejected() {
            OrderStatus::Rejected
        } else if row.rest > Qty::ZERO && row.date >= self.today {
            match row.filled > Qty::ZERO {
                true => OrderStatus::PartiallyFilled,
                false => OrderStatus::Accepted,
            }
        } else if self.successor(row).is_some() {
            OrderStatus::Replaced
        } else if row.is_immediate() {
            OrderStatus::Expired
        } else if canceled() {
            OrderStatus::Canceled
        } else if row.date < self.today {
            // Orders last for one day.
            OrderStatus::Expired
        } else {
            OrderStatus::Unknown
        }
    }

    /// Describes one of these rows.
    pub fn order(&self, row: &Row) -> Order {
        Order {
            reference: row.reference.clone(),
            client_order_id: None,
            side: row.side,
            kind: row.kind,
            venue_kind: Some(row.venue_kind.clone()),
            tif: row.tif,
            effect: Some(match row.side {
                Side::Buy => PositionEffect::Open,
                Side::Sell => PositionEffect::Reduce,
            }),
            qty: row.qty,
            filled: row.filled,
            average_price: row.average,
            status: self.status(row),
            replaced_by: self.successor(row).map(|next| next.reference.clone()),
            created_at: row.time,
        }
    }

    /// Finds the order that a new-order ticket describes. Without an identifier
    /// of its own, it can only be recognized by its properties.
    pub fn lookup(&self, ticket: &OrderTicket) -> Lookup {
        let candidates = self.iter().filter(|row| row.matches(ticket));
        let mut orders: Vec<_> = candidates.map(|row| self.order(self.latest(row))).collect();
        match orders.len() {
            0 => Lookup::NotFound,
            1 => Lookup::Found {
                order: orders.remove(0),
                matched: MatchBasis::Attributes,
            },
            _ => Lookup::Ambiguous(orders),
        }
    }

    /// Finds what became of a known order. Use this only for the rows of one
    /// day.
    pub fn lookup_number(&self, number: Option<&str>) -> Lookup {
        match self.find(number) {
            Some(row) => Lookup::Found {
                order: self.order(self.latest(row)),
                matched: MatchBasis::ExactId,
            },
            None => Lookup::NotFound,
        }
    }
}

#[cfg(test)]
mod tests {
    use cex_core::{InstrumentId, OrderId, VenueId};

    use super::*;

    #[test]
    fn knows_what_is_on_the_book() {
        let today = Date::parse("20261224").unwrap();
        let row = |date: Date, change: Change, rest: &str| Row {
            number: "1".into(),
            date,
            reference: OrderRef {
                instrument: InstrumentId::new(VenueId::new("test"), "005930"),
                order_id: OrderId::new("1"),
                routing: None,
            },
            original: None,
            change,
            side: Side::Buy,
            kind: None,
            tif: None,
            venue_kind: String::new(),
            price: Price::ZERO,
            average: None,
            qty: "3".parse().unwrap(),
            filled: Qty::ZERO,
            canceled: Qty::ZERO,
            rejected: Qty::ZERO,
            rest: rest.parse().unwrap(),
            time: None,
        };
        for (date, change, rest, expected) in [
            (today, Change::None, "3", true),
            (today, Change::Amends, "1", true),
            (today, Change::None, "0", false),
            (today, Change::Cancels, "3", false),
            (today.plus(-1), Change::None, "3", false),
        ] {
            assert_eq!(row(date, change, rest).rests(today), expected);
        }
    }
}
