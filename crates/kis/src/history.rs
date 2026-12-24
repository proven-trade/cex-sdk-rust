//! Order history, the venue's only source for the state of an order.

use std::collections::HashSet;

use cex_core::{Error, ErrorKind, Price, Qty, Side};
use cex_krx::history::{Change, Row, Rows};
use cex_krx::wire::{MAX_PAGES, decode, too_many_pages};
use cex_krx::{Date, Exchange};
use cex_runtime::Priority;
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::client::{Call, Environment, Kis};
use crate::trade::{Routing, kind, order_number, time_in_force};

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

fn change(wire: &Wire, active: bool) -> Change {
    if order_number(&wire.orgn_odno).is_none() {
        return Change::None;
    }
    match Change::read(&wire.sll_buy_dvsn_cd_name, active) {
        Change::Unclear if wire.cncl_yn == "Y" => Change::Cancels,
        change => change,
    }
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

impl Kis {
    fn row(&self, wire: Wire) -> Result<Row, Error> {
        let date = Date::parse(&wire.ord_dt).ok_or_else(|| unexpected("date"))?;
        let qty = |text: &str| number(text).map(Qty::new);
        let (filled, rest) = (qty(&wire.tot_ccld_qty)?, qty(&wire.rmn_qty)?);
        let number_text = order_number(&wire.odno).ok_or_else(|| unexpected("order number"))?;
        let routing = Routing {
            date,
            branch: wire.ord_gno_brno.trim().to_owned(),
            exchange: match self.inner.config.environment {
                Environment::Live => Exchange::parse(wire.exchange.trim()),
                // It has no other.
                Environment::Paper => Some(Exchange::Krx),
            },
        };
        let price = Price::new(number(&wire.ord_unpr)?);
        let average = Price::new(number(&wire.avg_prvs)?);
        Ok(Row {
            reference: self.reference(&wire.pdno, &number_text, &routing),
            number: number_text,
            date,
            change: change(&wire, filled > Qty::ZERO || rest > Qty::ZERO),
            original: order_number(&wire.orgn_odno),
            side: match wire.sll_buy_dvsn_cd.as_str() {
                "01" => Side::Sell,
                "02" => Side::Buy,
                _ => return Err(unexpected("side")),
            },
            kind: kind(&wire.ord_dvsn_cd, price),
            tif: time_in_force(&wire.ord_dvsn_cd),
            price,
            average: Some(average).filter(|price| *price > Price::ZERO),
            qty: qty(&wire.ord_qty)?,
            filled,
            canceled: qty(&wire.cncl_cfrm_qty)?,
            rejected: qty(&wire.rjct_qty)?,
            rest,
            time: date.time(&wire.ord_tmd),
            venue_kind: wire.ord_dvsn_cd,
        })
    }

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
                let row = self.row(wire)?;
                // New orders can move others to the next page.
                if seen.insert((row.date, row.number.clone())) {
                    rows.push(row);
                }
            }
            if !page.more {
                rows.reverse();
                return Ok(Rows::new(rows, self.today()));
            }
            keys = (content.ctx_area_fk100, content.ctx_area_nk100);
        }
        Err(too_many_pages())
    }
}
