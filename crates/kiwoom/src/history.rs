//! Order history, the venue's only source for the state of an order.

use std::collections::{HashMap, HashSet};

use cex_core::{Error, OrderKind, Price, Qty, Side};
use cex_krx::history::{Change, Row, Rows};
use cex_krx::{Date, Exchange};
use cex_runtime::Priority;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use tokio::time::Instant;

use crate::client::{Call, Environment, Kiwoom};
use crate::trade::{Kind, Routing, order_number};
use crate::wire::{as_price, as_qty, plain_code, qty, unexpected};

const HISTORY: Call = Call::new("/api/dostk/acnt", "kt00007", 1);

/// Which orders to list.
#[derive(Clone, Copy)]
pub(crate) enum Which {
    All,
    Open,
    Filled,
}

/// Restricts the history.
#[derive(Clone, Copy)]
pub(crate) struct Filter<'a> {
    /// Product, or everything if it is empty.
    pub(crate) code: &'a str,
    /// Lists orders from this number on.
    pub(crate) from: &'a str,
    pub(crate) which: Which,
}

impl<'a> Filter<'a> {
    /// Lists all orders of a product.
    pub(crate) fn product(code: &'a str) -> Self {
        Self {
            code,
            from: "",
            which: Which::All,
        }
    }
}

#[derive(Deserialize)]
struct HistoryPage {
    #[serde(default)]
    acnt_ord_cntr_prps_dtl: Vec<Wire>,
}

#[derive(Deserialize)]
struct Wire {
    ord_no: String,
    stk_cd: String,
    /// Name of the kind and duration.
    trde_tp: String,
    #[serde(deserialize_with = "as_qty")]
    ord_qty: Qty,
    #[serde(deserialize_with = "as_price")]
    ord_uv: Price,
    /// State of the request, such as `접수`.
    #[serde(default)]
    acpt_tp: String,
    #[serde(default)]
    ord_tm: String,
    #[serde(default)]
    ori_ord: String,
    /// Name of the side, such as `현금매수`.
    io_tp_nm: String,
    #[serde(deserialize_with = "as_qty")]
    cntr_qty: Qty,
    #[serde(deserialize_with = "as_price")]
    cntr_uv: Price,
    #[serde(deserialize_with = "as_qty")]
    ord_remnq: Qty,
    /// Quantity of a confirmed change.
    #[serde(default)]
    cnfm_qty: String,
    /// Whether this amends or cancels, such as `정정확인`.
    #[serde(default)]
    mdfy_cncl: String,
    #[serde(default)]
    dmst_stex_tp: String,
}

/// Reads the side from its name. An amendment or cancellation has it too.
pub(crate) fn side(name: &str) -> Option<Side> {
    match (name.contains("매수"), name.contains("매도")) {
        (true, false) => Some(Side::Buy),
        (false, true) => Some(Side::Sell),
        _ => None,
    }
}

impl Wire {
    /// Returns the order that this has certainly changed, and how much of it.
    /// `None` means all that was left.
    fn confirmed_change(&self) -> Option<(String, Option<Qty>)> {
        let original = order_number(&self.ori_ord)?;
        let confirmed = self.mdfy_cncl.contains("확인") && !self.acpt_tp.contains("거부");
        // Less can have been left than was requested.
        let size = qty(&self.cnfm_qty)?;
        let size = if size > Qty::ZERO { size } else { self.ord_qty };
        confirmed.then_some((original, Some(size).filter(|size| *size > Qty::ZERO)))
    }
}

/// Corrects orders that still show what changes have taken from them. Whether
/// the venue reduces the rest of the original is not documented, but the parts
/// of an order cannot be more than the whole.
fn settle(rows: &mut [Row], changes: Vec<(Date, String, Option<Qty>)>) {
    let mut taken: HashMap<(Date, String), Decimal> = HashMap::new();
    for (date, original, size) in changes {
        let size = size.map_or(Decimal::from(i64::MAX), Qty::get);
        *taken.entry((date, original)).or_default() += size;
    }
    for row in rows {
        if let Some(taken) = taken.get(&(row.date, row.number.clone())) {
            let left = row.qty.get() - row.filled.get() - taken;
            row.rest = row.rest.min(Qty::new(left.max(Decimal::ZERO)));
        }
    }
}

impl Kiwoom {
    fn row(&self, date: Date, wire: Wire) -> Result<Row, Error> {
        let number = order_number(&wire.ord_no).ok_or_else(|| unexpected("order number"))?;
        let original = order_number(&wire.ori_ord);
        let routing = Routing {
            date,
            exchange: self.exchange(Exchange::parse(wire.dmst_stex_tp.trim())),
        };
        let name = wire.trde_tp.trim();
        let kind = Kind::named(name);
        let (filled, rest) = (wire.cntr_qty, wire.ord_remnq);
        let description = format!("{} {}", wire.mdfy_cncl, wire.io_tp_nm);
        let change = match original {
            Some(_) => Change::read(&description, filled > Qty::ZERO || rest > Qty::ZERO),
            None => Change::None,
        };
        // What has neither traded nor rests on the book.
        let gone = wire.ord_qty.get() - filled.get() - rest.get();
        let gone = Qty::new(gone.max(Qty::ZERO.get()));
        let refused = wire.acpt_tp.contains("거부");
        let canceled = !refused && original.is_none() && description.contains("취소");
        let when = |condition: bool| if condition { gone } else { Qty::ZERO };
        Ok(Row {
            reference: self.reference(plain_code(&wire.stk_cd), &number, routing),
            number,
            date,
            original,
            change,
            side: side(&wire.io_tp_nm).ok_or_else(|| unexpected("side"))?,
            kind: kind.map(|kind| match kind.market {
                true => OrderKind::Market,
                false => OrderKind::Limit(wire.ord_uv),
            }),
            tif: kind.map(|kind| kind.tif),
            venue_kind: kind.map_or(name, |kind| kind.code).to_owned(),
            price: wire.ord_uv,
            average: Some(wire.cntr_uv).filter(|price| *price > Price::ZERO),
            qty: wire.ord_qty,
            filled,
            canceled: when(canceled),
            rejected: when(refused),
            rest,
            time: date.time(&wire.ord_tm.replace(':', "")),
        })
    }

    /// Returns where an order is. Paper trading has only one exchange.
    pub(crate) fn exchange(&self, reported: Option<Exchange>) -> Option<Exchange> {
        match self.inner.config.environment {
            Environment::Live => reported,
            Environment::Paper => Some(Exchange::Krx),
        }
    }

    /// Lists orders of a range of days, including both ends. The venue takes
    /// one request per day.
    pub(crate) async fn history(
        &self,
        deadline: Instant,
        (first, last): (Date, Date),
        filter: Filter<'_>,
        priority: Priority,
    ) -> Result<Rows, Error> {
        let exchange = match self.inner.config.environment {
            Environment::Live => "%",
            Environment::Paper => "KRX",
        };
        let which = match filter.which {
            Which::All => "1",
            Which::Open => "3",
            Which::Filled => "4",
        };
        let mut rows = Vec::new();
        let mut changes = Vec::new();
        let mut seen = HashSet::new();
        let mut date = first;
        while date <= last {
            let body = json!({
                "ord_dt": date.to_string(),
                "qry_tp": which,
                // Stocks, without bonds.
                "stk_bond_tp": "1",
                "sell_tp": "0",
                "stk_cd": filter.code,
                "fr_ord_no": filter.from,
                "dmst_stex_tp": exchange,
            });
            let pages: Vec<HistoryPage> =
                self.query_all(deadline, HISTORY, priority, &body).await?;
            let wires = pages
                .into_iter()
                .flat_map(|page| page.acnt_ord_cntr_prps_dtl);
            for wire in wires {
                let change = wire.confirmed_change();
                let row = self.row(date, wire)?;
                // Pages can overlap when new orders arrive.
                if seen.insert((date, row.number.clone())) {
                    changes.extend(change.map(|(original, size)| (date, original, size)));
                    rows.push(row);
                }
            }
            date = date.plus(1);
            while date.is_weekend() {
                date = date.plus(1);
            }
        }
        settle(&mut rows, changes);
        rows.sort_by(|a, b| (a.date, &a.number).cmp(&(b.date, &b.number)));
        Ok(Rows::new(rows, self.today()))
    }
}
