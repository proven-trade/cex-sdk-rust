//! Cash and holdings.

use cex_core::{
    AccountRead, Balance, Error, ErrorKind, InstrumentId, Money, Position, PositionRead, Price, Qty,
};
use cex_runtime::{Priority, Query};
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::client::{Account, Call, Kis};
use crate::error::decode;

const BALANCE: Call = Call {
    path: "/uapi/domestic-stock/v1/trading/inquire-balance",
    live: "TTTC8434R",
    paper: Some("VTTC8434R"),
};
const BUYING_POWER: Call = Call {
    path: "/uapi/domestic-stock/v1/trading/inquire-psbl-order",
    live: "TTTC8908R",
    paper: Some("VTTC8908R"),
};
/// More pages than any account needs, in case the venue repeats itself.
pub(crate) const MAX_PAGES: usize = 200;

#[derive(Deserialize)]
struct BalancePage {
    #[serde(default)]
    output1: Vec<Holding>,
    #[serde(default)]
    output2: Vec<Cash>,
    #[serde(default)]
    ctx_area_fk100: String,
    #[serde(default)]
    ctx_area_nk100: String,
}

#[derive(Deserialize)]
struct Holding {
    pdno: String,
    hldg_qty: Decimal,
    ord_psbl_qty: Qty,
    pchs_avg_pric: Price,
    evlu_pfls_amt: Money,
}

#[derive(Deserialize)]
struct Cash {
    /// Deposit after everything traded so far has settled.
    prvs_rcdl_excc_amt: Money,
}

#[derive(Deserialize)]
struct Power {
    output: PowerOutput,
}

#[derive(Deserialize)]
struct PowerOutput {
    /// Amount that can be bought without borrowing.
    nrcvb_buy_amt: Money,
}

impl Kis {
    pub(crate) fn account(&self) -> Result<&Account, Error> {
        self.inner.config.account.as_ref().ok_or_else(|| {
            let message = "this needs an account in the settings";
            Error::new(ErrorKind::Validation, message)
        })
    }

    /// Starts a query about the account.
    pub(crate) fn account_query(&self) -> Result<Query, Error> {
        let account = self.account()?;
        Ok(Query::new()
            .with("CANO", &account.number)
            .with("ACNT_PRDT_CD", &account.product))
    }

    async fn balance_page(
        &self,
        keys: (&str, &str),
        next: bool,
    ) -> Result<(BalancePage, bool), Error> {
        let query = self
            .account_query()?
            .with("AFHR_FLPR_YN", "N")
            .with("OFL_YN", "")
            // One row per product, not per loan.
            .with("INQR_DVSN", "02")
            .with("UNPR_DVSN", "01")
            .with("FUND_STTL_ICLD_YN", "N")
            .with("FNCG_AMT_AUTO_RDPT_YN", "N")
            .with("PRCS_DVSN", "00")
            .with("CTX_AREA_FK100", keys.0)
            .with("CTX_AREA_NK100", keys.1);
        let page = self.query(BALANCE, Priority::Query, &query, next).await?;
        Ok((decode(&page.body)?, page.more))
    }

    async fn power(&self, code: &str) -> Result<Money, Error> {
        let query = self
            .account_query()?
            .with("PDNO", code)
            .with("ORD_UNPR", "")
            // Only market orders take the margin rate of the product into
            // account.
            .with("ORD_DVSN", "01")
            .with("CMA_EVLU_AMT_ICLD_YN", "N")
            .with("OVRS_ICLD_YN", "N");
        let page = self
            .query(BUYING_POWER, Priority::Query, &query, false)
            .await?;
        Ok(decode::<Power>(&page.body)?.output.nrcvb_buy_amt)
    }
}

impl AccountRead for Kis {
    /// Fetches the cash in won. The total is the deposit after settlement of
    /// all trades so far, so shares already bought are not counted twice. The
    /// available amount excludes credit.
    async fn balances(&self) -> Result<Vec<Balance>, Error> {
        let (page, _) = self.balance_page(("", ""), false).await?;
        let cash = page
            .output2
            .first()
            .ok_or_else(|| Error::new(ErrorKind::Decode, "the response has no cash balance"))?;
        Ok(vec![Balance {
            asset: "KRW".into(),
            total: cash.prvs_rcdl_excc_amt,
            available: self.power("").await?,
        }])
    }

    /// Fetches how much can be bought without credit.
    async fn buying_power(&self, id: &InstrumentId) -> Result<Money, Error> {
        self.power(self.code(id)?).await
    }
}

impl PositionRead for Kis {
    /// Fetches the holdings, including products this adapter cannot trade.
    async fn positions(&self) -> Result<Vec<Position>, Error> {
        let mut positions = Vec::new();
        let mut keys = (String::new(), String::new());
        for number in 0..MAX_PAGES {
            let (page, more) = self.balance_page((&keys.0, &keys.1), number > 0).await?;
            let held = page
                .output1
                .into_iter()
                .filter(|row| !row.hldg_qty.is_zero());
            positions.extend(held.map(|row| Position {
                instrument: InstrumentId::new(self.inner.venue.clone(), row.pdno),
                net: row.hldg_qty,
                closable: Some(row.ord_psbl_qty),
                entry_price: Some(row.pchs_avg_pric),
                unrealized: Some(row.evlu_pfls_amt),
            }));
            if !more {
                return Ok(positions);
            }
            keys = (page.ctx_area_fk100, page.ctx_area_nk100);
        }
        Err(too_many_pages())
    }
}

/// A partial result could be mistaken for a complete one.
pub(crate) fn too_many_pages() -> Error {
    Error::new(ErrorKind::Decode, "the result does not end")
}
