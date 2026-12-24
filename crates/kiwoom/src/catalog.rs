//! Listed products and their order rules.

use std::collections::BTreeMap;

use cex_core::{
    EquityInstrument, EquityKind, Error, ErrorKind, InstrumentCatalog, InstrumentId, PriceLimits,
    Qty, Timestamp,
};
use cex_krx::token::Issuer;
use cex_krx::{next_rule_change, ticks};
use cex_runtime::Priority;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;

use crate::client::{Call, Kiwoom};

const LIST: Call = Call::new("/api/dostk/stkinfo", "ka10099", 5);
const SINGLE: Call = Call::new("/api/dostk/stkinfo", "ka10100", 5);

/// Lists that contain stocks or ETFs: KOSPI, KOSDAQ, ETFs, REITs and
/// infrastructure funds.
const MARKETS: [&str; 5] = ["0", "10", "8", "6", "2"];

#[derive(Deserialize)]
struct List {
    #[serde(default)]
    list: Vec<Listing>,
}

/// One product.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Listing {
    code: String,
    name: String,
    market_code: String,
    #[serde(default)]
    state: String,
    #[serde(default)]
    audit_info: String,
}

impl Listing {
    pub(crate) fn halted(&self) -> bool {
        [&self.state, &self.audit_info]
            .iter()
            .any(|text| text.contains("거래정지"))
    }

    /// Returns the market and the kind, or `None` for products that this
    /// adapter does not trade, such as ETNs and warrants.
    fn class(&self) -> Option<(&'static str, EquityKind)> {
        match self.market_code.trim() {
            // REITs and infrastructure funds trade under the rules for stocks.
            "0" | "6" | "2" => Some(("KOSPI", EquityKind::Stock)),
            "10" => Some(("KOSDAQ", EquityKind::Stock)),
            "8" => Some(("KOSPI", EquityKind::Etf)),
            _ => None,
        }
    }
}

impl Kiwoom {
    pub(crate) async fn listing(&self, code: &str) -> Result<Listing, Error> {
        let body = json!({"stk_cd": code});
        let listing: Listing = self.query(SINGLE, Priority::Query, &body).await?;
        if listing.code.trim() != code {
            return Err(not_listed(code));
        }
        Ok(listing)
    }

    fn instrument_from(&self, listing: &Listing, at: Timestamp) -> Option<EquityInstrument> {
        let (market, kind) = listing.class()?;
        Some(EquityInstrument {
            id: InstrumentId::new(self.inner.venue.clone(), listing.code.trim()),
            name: listing.name.trim().into(),
            market: market.into(),
            ticks: ticks(kind),
            kind,
            lot: Qty::new(Decimal::ONE),
            price_limits: None,
            halted: listing.halted(),
            updated_at: at,
        })
    }
}

impl InstrumentCatalog for Kiwoom {
    /// Fetches all stocks and ETFs of KOSPI and KOSDAQ, sorted by code. The
    /// list has no price limits, so fetch a product by itself before ordering.
    async fn instruments(&self) -> Result<Vec<EquityInstrument>, Error> {
        let at = self.now();
        let mut by_code = BTreeMap::new();
        for market in MARKETS {
            let body = json!({"mrkt_tp": market});
            let deadline = self.deadline();
            let pages: Vec<List> = self
                .query_all(deadline, LIST, Priority::Query, &body)
                .await?;
            for listing in pages.iter().flat_map(|page| &page.list) {
                if let Some(instrument) = self.instrument_from(listing, at) {
                    by_code.insert(instrument.id.code.clone(), instrument);
                }
            }
        }
        Ok(by_code.into_values().collect())
    }

    async fn instrument(&self, code: &str) -> Result<EquityInstrument, Error> {
        // Taken before the queries, so that limits never outlive their day.
        let now = self.now();
        let listing = self.listing(code).await?;
        let instrument = self.instrument_from(&listing, now);
        let mut instrument = instrument.ok_or_else(|| not_listed(code))?;
        let limits = self.quote(code).await?.limits();
        instrument.price_limits = limits.map(|(lower, upper)| PriceLimits {
            lower,
            upper,
            valid_until: next_rule_change(now),
        });
        Ok(instrument)
    }
}

fn not_listed(code: &str) -> Error {
    let message = format!("{code} is not a listed stock or ETF");
    Error::new(ErrorKind::NotFound, message)
}
