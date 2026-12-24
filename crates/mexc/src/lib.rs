//! Mexc spot markets.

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
    const ID: &'static str = "mexc-spot";
    const URL: &'static str = "https://api.mexc.com";
    const RATE: u32 = 2;
    fn success(v: &Value) -> bool {
        v.get("code").is_none()
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/api/v3/exchangeInfo", &[]).await?;
        rows(&v["symbols"])?
            .iter()
            .filter(|a| a["status"] == "1" && a["isSpotTradingAllowed"] == true)
            .map(|a| {
                let mut p = t.pair(
                    text(&a["symbol"])?,
                    text(&a["baseAsset"])?,
                    text(&a["quoteAsset"])?,
                )?;
                p.min_notional = Some(num(&a["quoteAmountPrecision"])?);
                p.min_qty = Some(num(&a["baseSizePrecision"])?);
                rules(
                    p,
                    Price::new(unit(&a["quotePrecision"])?),
                    Qty::new(unit(&a["baseAssetPrecision"])?),
                )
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
        let unit = match r.interval {
            Interval::M3 => return Err(unsupported()),
            Interval::H1 => "60m",
            Interval::W1 => "1W",
            i => interval(i)?,
        };
        // With only an endTime the server returns the latest bars.
        if let Some(before) = r.before {
            let n = r.limit.min(500);
            let start = (before.0 - n as i64 * minutes(r.interval)? * 60_000).max(0);
            let v = t
                .get(
                    "/api/v3/klines",
                    &[
                        ("symbol", &id.code),
                        ("interval", unit),
                        ("limit", &n.to_string()),
                        ("startTime", &start.to_string()),
                        ("endTime", &(before.0 - 1).to_string()),
                    ],
                )
                .await?;
            return rows(&v)?.iter().map(kline).collect();
        }
        v3::candles(t, id, r, unit).await
    }
}

mod stream;
