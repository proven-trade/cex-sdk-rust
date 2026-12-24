//! Order history, the venue's only source for the state of an order.

use std::collections::HashSet;

use cex_core::{Error, ErrorKind, Order, OrderKind, OrderStatus, PositionEffect, Price, Qty, Side};
use cex_core::{TimeInForce, Timestamp};
use cex_runtime::Priority;
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::account::{MAX_PAGES, too_many_pages};
use crate::client::{Call, Environment, Kis};
use crate::error::decode;
use crate::time::Date;
use crate::trade::{Exchange, Routing, kind, order_number, time_in_force};

const HISTORY: Call = Call {
    path: "/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
    live: "TTTC0081R",
    paper: Some("VTTC0081R"),
};

/// Which orders to list.
#[derive(Clone, Copy)]
pub(crate) struct Filter<'a> {
    pub(crate) code: &'a str,
    pub(crate) number: &'a str,
    /// `00` for all orders, `01` for filled and `02` for unfilled ones.
    pub(crate) filled: &'static str,
}

impl<'a> Filter<'a> {
    /// Lists all orders of a product, or everything if the code is empty.
    pub(crate) fn product(code: &'a str) -> Self {
        Self {
            code,
            number: "",
            filled: "00",
        }
    }
}

#[derive(Deserialize)]
struct HistoryPage {
    #[serde(default)]
    output1: Vec<Wire>,
    #[serde(default)]
    ctx_area_fk100: String,
    #[serde(default)]
    ctx_area_nk100: String,
}

#[derive(Deserialize)]
struct Wire {
    ord_dt: String,
    #[serde(default)]
    ord_gno_brno: String,
    odno: String,
    #[serde(default)]
    orgn_odno: String,
    sll_buy_dvsn_cd: String,
    #[serde(default)]
    sll_buy_dvsn_cd_name: String,
    pdno: String,
    ord_qty: String,
    ord_unpr: String,
    #[serde(default)]
    ord_tmd: String,
    tot_ccld_qty: String,
    #[serde(default)]
    avg_prvs: String,
    #[serde(default)]
    cncl_yn: String,
    #[serde(default)]
    ord_dvsn_cd: String,
    #[serde(default)]
    cncl_cfrm_qty: String,
    rmn_qty: String,
    #[serde(default)]
    rjct_qty: String,
    // The venue spells it like this, at least in some places.
    #[serde(default, rename = "excg_id_dvsn_Cd", alias = "excg_id_dvsn_cd")]
    exchange: String,
}

/// How a row relates to its original order.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    None,
    Amends,
    Cancels,
    /// The venue does not document how it marks changes, and this row shows no
    /// sign that is known.
    Unclear,
}

impl Change {
    fn of(wire: &Wire, active: bool) -> Self {
        let name = wire.sll_buy_dvsn_cd_name.to_uppercase();
        if order_number(&wire.orgn_odno).is_none() {
            Self::None
        } else if name.contains("취소") || name.contains("CANCEL") {
            Self::Cancels
        } else if name.contains("정정") || active {
            // A cancellation can neither rest on the book nor trade.
            Self::Amends
        } else if wire.cncl_yn == "Y" {
            Self::Cancels
        } else {
            Self::Unclear
        }
    }
}

/// One order, amendment or cancellation.
pub(crate) struct Row {
    pub(crate) code: String,
    pub(crate) number: String,
    pub(crate) routing: Routing,
    /// Number of the order that this one changes.
    pub(crate) original: Option<String>,
    change: Change,
    pub(crate) side: Side,
    pub(crate) division: String,
    pub(crate) price: Price,
    pub(crate) average: Option<Price>,
    pub(crate) qty: Qty,
    pub(crate) filled: Qty,
    canceled: Qty,
    rejected: Qty,
    rest: Qty,
    pub(crate) time: Option<Timestamp>,
}

/// Reads a number that may be blank.
fn number(text: &str) -> Result<Decimal, Error> {
    match text.trim() {
        "" => Ok(Decimal::ZERO),
        text => text.parse().map_err(|_| unexpected("number")),
    }
}

fn unexpected(what: &str) -> Error {
    let message = format!("the order history has an unexpected {what}");
    Error::new(ErrorKind::Decode, message)
}

impl Row {
    fn read(wire: Wire, environment: Environment) -> Result<Self, Error> {
        let date = Date::parse(&wire.ord_dt).ok_or_else(|| unexpected("date"))?;
        let qty = |text: &str| number(text).map(Qty::new);
        let (filled, rest) = (qty(&wire.tot_ccld_qty)?, qty(&wire.rmn_qty)?);
        Ok(Self {
            number: order_number(&wire.odno).ok_or_else(|| unexpected("order number"))?,
            routing: Routing {
                date,
                branch: wire.ord_gno_brno.trim().to_owned(),
                exchange: match environment {
                    Environment::Live => Exchange::parse(wire.exchange.trim()),
                    // It has no other.
                    Environment::Paper => Some(Exchange::Krx),
                },
            },
            change: Change::of(&wire, filled > Qty::ZERO || rest > Qty::ZERO),
            original: order_number(&wire.orgn_odno),
            side: match wire.sll_buy_dvsn_cd.as_str() {
                "01" => Side::Sell,
                "02" => Side::Buy,
                _ => return Err(unexpected("side")),
            },
            price: Price::new(number(&wire.ord_unpr)?),
            average: Some(Price::new(number(&wire.avg_prvs)?)).filter(|price| *price > Price::ZERO),
            qty: qty(&wire.ord_qty)?,
            filled,
            canceled: qty(&wire.cncl_cfrm_qty)?,
            rejected: qty(&wire.rjct_qty)?,
            rest,
            time: date.time(&wire.ord_tmd),
            code: wire.pdno,
            division: wire.ord_dvsn_cd,
        })
    }
}

impl Row {
    pub(crate) fn kind(&self) -> Option<OrderKind> {
        kind(&self.division, self.price)
    }

    /// Whether something of the order is still on the book.
    pub(crate) fn rests(&self, today: Date) -> bool {
        self.rest > Qty::ZERO && self.routing.date == today && self.change != Change::Cancels
    }

    fn is_filled(&self) -> bool {
        self.qty > Qty::ZERO && self.filled >= self.qty
    }

    fn is_rejected(&self) -> bool {
        self.rejected > Qty::ZERO && self.rest == Qty::ZERO && self.filled == Qty::ZERO
    }

    /// Whether the rest was dropped right away by design.
    fn is_immediate(&self) -> bool {
        matches!(
            time_in_force(&self.division),
            Some(TimeInForce::Ioc | TimeInForce::Fok)
        )
    }

    /// Whether the order ended in a way that an amendment could explain.
    pub(crate) fn may_be_replaced(&self) -> bool {
        self.rest == Qty::ZERO
            && !self.is_filled()
            && !self.is_rejected()
            && !self.is_immediate()
            && self.change != Change::Cancels
    }

    fn status(&self, replaced: bool, today: Date) -> OrderStatus {
        if self.is_filled() {
            OrderStatus::Filled
        } else if self.is_rejected() {
            OrderStatus::Rejected
        } else if self.rest > Qty::ZERO && self.routing.date >= today {
            match self.filled > Qty::ZERO {
                true => OrderStatus::PartiallyFilled,
                false => OrderStatus::Accepted,
            }
        } else if replaced {
            OrderStatus::Replaced
        } else if self.is_immediate() {
            OrderStatus::Expired
        } else if self.canceled > Qty::ZERO {
            OrderStatus::Canceled
        } else if self.routing.date < today {
            // Orders last for one day.
            OrderStatus::Expired
        } else {
            OrderStatus::Unknown
        }
    }
}

/// Orders of some days, oldest first.
pub(crate) struct Rows(Vec<Row>);

impl Rows {
    pub(crate) fn iter(&self) -> std::slice::Iter<'_, Row> {
        self.0.iter()
    }

    /// Finds an order by its number. Use this only for the rows of one day.
    pub(crate) fn find(&self, number: Option<&str>) -> Option<&Row> {
        self.iter().find(|row| Some(row.number.as_str()) == number)
    }

    /// Whether a change certainly replaced its original order.
    fn amends(&self, row: &Row) -> bool {
        match row.change {
            Change::Amends => true,
            // Only an order can be changed itself, not a cancellation.
            Change::Unclear => self.iter().any(|other| {
                other.routing.date == row.routing.date
                    && other.original.as_ref() == Some(&row.number)
            }),
            Change::None | Change::Cancels => false,
        }
    }

    /// Returns the amendment that took over from an order.
    fn successor(&self, row: &Row) -> Option<&Row> {
        let candidates = self.iter().filter(|other| {
            other.routing.date == row.routing.date
                && other.original.as_ref() == Some(&row.number)
                && other.number != row.number
                && self.amends(other)
                && !other.is_rejected()
        });
        candidates
            .max_by_key(|row| &row.number)
            .filter(|_| row.may_be_replaced())
    }

    /// Follows amendments to the order that is alive now.
    pub(crate) fn latest<'a>(&'a self, mut row: &'a Row) -> &'a Row {
        for _ in 0..self.0.len() {
            match self.successor(row) {
                Some(next) => row = next,
                None => break,
            }
        }
        row
    }
}

impl Kis {
    /// Lists orders of a range of days, including both ends.
    pub(crate) async fn history(
        &self,
        (first, last): (Date, Date),
        filter: Filter<'_>,
        priority: Priority,
    ) -> Result<Rows, Error> {
        let environment = self.inner.config.environment;
        let exchange = match environment {
            Environment::Live => "ALL",
            Environment::Paper => "KRX",
        };
        let base = self
            .account_query()?
            .with("INQR_STRT_DT", first)
            .with("INQR_END_DT", last)
            .with("SLL_BUY_DVSN_CD", "00")
            .with("PDNO", filter.code)
            .with("ORD_GNO_BRNO", "")
            .with("ODNO", filter.number)
            .with("CCLD_DVSN", filter.filled)
            .with("INQR_DVSN", "00")
            .with("INQR_DVSN_1", "")
            .with("INQR_DVSN_3", "00")
            .with("EXCG_ID_DVSN_CD", exchange);
        let mut rows: Vec<Row> = Vec::new();
        let mut seen = HashSet::new();
        let mut keys = (String::new(), String::new());
        let deadline = self.deadline();
        for page in 0..MAX_PAGES {
            let query = base
                .clone()
                .with("CTX_AREA_FK100", &keys.0)
                .with("CTX_AREA_NK100", &keys.1);
            let page = self
                .query_until(deadline, HISTORY, priority, &query, page > 0)
                .await?;
            let content: HistoryPage = decode(&page.body)?;
            for wire in content.output1 {
                let row = Row::read(wire, environment)?;
                // New orders can move others to the next page.
                if seen.insert((row.routing.date, row.number.clone())) {
                    rows.push(row);
                }
            }
            if !page.more {
                rows.reverse();
                return Ok(Rows(rows));
            }
            keys = (content.ctx_area_fk100, content.ctx_area_nk100);
        }
        Err(too_many_pages())
    }

    pub(crate) fn order_from(&self, row: &Row, rows: &Rows) -> Order {
        let successor = rows.successor(row);
        let reference = |row: &Row| self.reference(&row.code, &row.number, &row.routing);
        Order {
            reference: reference(row),
            client_order_id: None,
            side: row.side,
            kind: row.kind(),
            venue_kind: Some(row.division.clone()),
            tif: time_in_force(&row.division),
            effect: Some(match row.side {
                Side::Buy => PositionEffect::Open,
                Side::Sell => PositionEffect::Reduce,
            }),
            qty: row.qty,
            filled: row.filled,
            average_price: row.average,
            status: row.status(successor.is_some(), self.today()),
            replaced_by: successor.map(reference),
            created_at: row.time,
        }
    }
}
