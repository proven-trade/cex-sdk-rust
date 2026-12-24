//! Binance spot markets.

use cex_core::*;
use cex_spot::v3;
use cex_spot::{Client, Exchange, Transport, wire::*};
pub use cex_spot::{Config, Credentials};
use serde_json::Value;

/// Spot market client with optional account and order access.
pub type Spot = Client<Api, v3::Signed>;
/// Exchange-specific REST format.
pub struct Api;
impl v3::Trading for Api {
    const API: v3::Protocol = v3::Protocol::Binance;
}
impl Exchange for Api {
    const ID: &'static str = "binance-spot";
    const URL: &'static str = "https://api.binance.com";
    const RATE: u32 = 3;
    fn success(v: &Value) -> bool {
        v.get("code").is_none()
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t
            .get(
                "/api/v3/exchangeInfo",
                &[("permissions", "SPOT"), ("showPermissionSets", "false")],
            )
            .await?;
        rows(&v["symbols"])?
            .iter()
            .filter(|a| a["status"] == "TRADING" && a["isSpotTradingAllowed"] == true)
            .map(|a| {
                let mut p = t.pair(
                    text(&a["symbol"])?,
                    text(&a["baseAsset"])?,
                    text(&a["quoteAsset"])?,
                )?;
                let filters = rows(&a["filters"])?;
                let find = |key: &str| filters.iter().find(|f| f["filterType"] == key);
                let lot = find("LOT_SIZE").ok_or_else(invalid)?;
                let price = find("PRICE_FILTER").ok_or_else(invalid)?;
                p.limits.min_price = v3::boundary(&price["minPrice"])?;
                p.limits.max_price = v3::boundary(&price["maxPrice"])?;
                p.limits.max_qty = v3::boundary(&lot["maxQty"])?;
                p.limits.max_notional = match find("NOTIONAL") {
                    Some(filter) => v3::boundary(&filter["maxNotional"])?,
                    None => None,
                };
                p.limits.disabled = a["orderTypes"]
                    .as_array()
                    .is_some_and(|types| !types.iter().any(|t| t == "LIMIT"));
                p.min_qty = Some(num(&lot["minQty"])?);
                p.min_notional = find("NOTIONAL")
                    .or_else(|| find("MIN_NOTIONAL"))
                    .map(|f| num(&f["minNotional"]))
                    .transpose()?;
                rules(p, num(&price["tickSize"])?, num(&lot["stepSize"])?)
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        v3::ticker(t, id).await
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        v3::snapshot(t, id, depth).await
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        v3::trades(t, id, limit).await
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        v3::candles(t, id, r, interval(r.interval)?).await
    }
}

mod stream;
