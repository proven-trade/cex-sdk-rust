//! Cash and holdings.

use cex_core::{
    AccountRead, Balance, Error, InstrumentId, Money, Position, PositionRead, Price, Qty,
};
use cex_krx::wire::plain;
use cex_runtime::Priority;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;

use crate::client::{Call, Kiwoom};
use crate::wire::{as_money, as_number, as_price, as_qty, plain_code};

const DEPOSIT: Call = Call::new("/api/dostk/acnt", "kt00001", 1);
const BUYING_POWER: Call = Call::new("/api/dostk/acnt", "kt00010", 5);
const HOLDINGS: Call = Call::new("/api/dostk/acnt", "kt00018", 1);

#[derive(Deserialize)]
struct Deposit {
    /// Deposit after everything traded so far has settled.
    #[serde(deserialize_with = "as_money")]
    d2_entra: Money,
    /// Amount for products that must be paid in full.
    #[serde(rename = "100stk_ord_alow_amt", deserialize_with = "as_money")]
    available: Money,
}

#[derive(Deserialize)]
struct Power {
    /// Amount that can be bought when paying in full.
    #[serde(deserialize_with = "as_money")]
    profa_100ord_alow_amt: Money,
}

#[derive(Deserialize)]
struct Holdings {
    #[serde(default)]
    acnt_evlt_remn_indv_tot: Vec<Holding>,
}

#[derive(Deserialize)]
struct Holding {
    stk_cd: String,
    #[serde(deserialize_with = "as_number")]
    rmnd_qty: Decimal,
    #[serde(deserialize_with = "as_qty")]
    trde_able_qty: Qty,
    #[serde(deserialize_with = "as_price")]
    pur_pric: Price,
    #[serde(deserialize_with = "as_money")]
    evltv_prft: Money,
}

impl AccountRead for Kiwoom {
    /// Fetches the cash in won. The total is the deposit after settlement of
    /// all trades so far, so shares already bought are not counted twice. The
    /// available amount excludes credit.
    async fn balances(&self) -> Result<Vec<Balance>, Error> {
        // `3` asks for estimates that include today's trades.
        let body = json!({"qry_tp": "3"});
        let deposit: Deposit = self.query(DEPOSIT, Priority::Query, &body).await?;
        Ok(vec![Balance {
            asset: "KRW".into(),
            total: deposit.d2_entra,
            available: deposit.available,
        }])
    }

    /// Fetches how much can be bought without credit at the current price. This
    /// takes two requests, because the venue wants to know the price.
    async fn buying_power(&self, id: &InstrumentId) -> Result<Money, Error> {
        let code = self.code(id)?;
        let price = plain(self.quote(code).await?.cur_prc.get());
        let body = json!({"stk_cd": code, "trde_tp": "2", "uv": price});
        let power: Power = self.query(BUYING_POWER, Priority::Query, &body).await?;
        Ok(power.profa_100ord_alow_amt)
    }
}

impl PositionRead for Kiwoom {
    /// Fetches the holdings, including products this adapter cannot trade.
    async fn positions(&self) -> Result<Vec<Position>, Error> {
        // `1` combines the lots of a product.
        let body = json!({"qry_tp": "1", "dmst_stex_tp": "KRX"});
        let deadline = self.deadline();
        let pages: Vec<Holdings> = self
            .query_all(deadline, HOLDINGS, Priority::Query, &body)
            .await?;
        let rows = pages
            .into_iter()
            .flat_map(|page| page.acnt_evlt_remn_indv_tot);
        let held = rows.filter(|row| !row.rmnd_qty.is_zero());
        let position = |row: Holding| Position {
            instrument: InstrumentId::new(self.inner.venue.clone(), plain_code(&row.stk_cd)),
            net: row.rmnd_qty,
            closable: Some(row.trde_able_qty),
            entry_price: Some(row.pur_pric),
            unrealized: Some(row.evltv_prft),
        };
        Ok(held.map(position).collect())
    }
}
