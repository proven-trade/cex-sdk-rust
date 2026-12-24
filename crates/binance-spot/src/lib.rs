//! Binance spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::v3;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;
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
