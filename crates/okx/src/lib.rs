//! Okx spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "okx-spot";
    const URL: &'static str = "https://www.okx.com";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["code"] == "0"
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t
            .get("/api/v5/public/instruments", &[("instType", "SPOT")])
            .await?;
        rows(&v["data"])?
            .iter()
            .filter(|a| a["state"] == "live")
            .map(|a| {
                let mut p = t.pair(
                    text(&a["instId"])?,
                    text(&a["baseCcy"])?,
                    text(&a["quoteCcy"])?,
                )?;
                p.min_qty = Some(num(&a["minSz"])?);
                rules(p, num(&a["tickSz"])?, num(&a["lotSz"])?)
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t
            .get("/api/v5/market/ticker", &[("instId", &id.code)])
            .await?;
        let a = &v["data"][0];
        matches_symbol(&a["instId"], id)?;
        last(id, &a["last"], Some(ms(&a["ts"])?))
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                "/api/v5/market/books",
                &[("instId", &id.code), ("sz", &depth.min(400).to_string())],
            )
            .await?;
        let a = &v["data"][0];
        book(id, &a["bids"], &a["asks"], Some(ms(&a["ts"])?), None)
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/api/v5/market/trades",
                &[("instId", &id.code), ("limit", &limit.min(500).to_string())],
            )
            .await?;
        rows(&v["data"])?
            .iter()
            .map(|a| {
                matches_symbol(&a["instId"], id)?;
                trade(
                    id,
                    &a["tradeId"],
                    &a["px"],
                    &a["sz"],
                    ms(&a["ts"])?,
                    side(&a["side"]),
                )
            })
            .collect()
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        let unit = match r.interval {
            Interval::H1 => "1H",
            Interval::H4 => "4H",
            Interval::D1 => "1Dutc",
            Interval::W1 => "1Wutc",
            i => interval(i)?,
        };
        let n = r.limit.min(100).to_string();
        let mut params = vec![("instId", id.code.as_str()), ("bar", unit), ("limit", &n)];
        let end = r.before.map(|b| b.0.to_string());
        let path = if let Some(end) = &end {
            params.push(("after", end));
            "/api/v5/market/history-candles"
        } else {
            "/api/v5/market/candles"
        };
        let v = t.get(path, &params).await?;
        rows(&v["data"])?.iter().map(kline).collect()
    }
}

mod stream;
