//! Kraken spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

fn pair(v: &Value) -> Result<&Value, Error> {
    // Kraken uses a canonical response key even when queried by altname.
    let mut pairs = v["result"]
        .as_object()
        .ok_or_else(invalid)?
        .iter()
        .filter(|(k, _)| *k != "last");
    let (_, value) = pairs.next().ok_or_else(invalid)?;
    if pairs.next().is_some() {
        return Err(invalid());
    }
    Ok(value)
}
impl Exchange for Api {
    const ID: &'static str = "kraken-spot";
    const URL: &'static str = "https://api.kraken.com/0/public";
    const RATE: u32 = 1;
    fn success(v: &Value) -> bool {
        v["error"].as_array().is_some_and(Vec::is_empty)
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/AssetPairs", &[]).await?;
        v["result"]
            .as_object()
            .ok_or_else(invalid)?
            .values()
            .filter(|a| a["status"] == "online")
            .map(|a| {
                let (base, quote) = text(&a["wsname"])?.split_once('/').ok_or_else(invalid)?;
                let mut p = t.pair(text(&a["altname"])?, base, quote)?;
                p.min_qty = Some(num(&a["ordermin"])?);
                p.min_notional = Some(num(&a["costmin"])?);
                rules(
                    p,
                    num(&a["tick_size"])?,
                    Qty::new(unit(&a["lot_decimals"])?),
                )
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t.get("/Ticker", &[("pair", &id.code)]).await?;
        last(id, &pair(&v)?["c"][0], None)
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                "/Depth",
                &[("pair", &id.code), ("count", &depth.min(500).to_string())],
            )
            .await?;
        let a = pair(&v)?;
        book(id, &a["bids"], &a["asks"], None, None)
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/Trades",
                &[("pair", &id.code), ("count", &limit.min(1000).to_string())],
            )
            .await?;
        rows(pair(&v)?)?
            .iter()
            .rev()
            .map(|a| trade(id, &a[6], &a[0], &a[1], seconds(&a[2])?, side(&a[3])))
            .collect()
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        if matches!(r.interval, Interval::M3) {
            return Err(unsupported());
        }
        let v = t
            .get(
                "/OHLC",
                &[
                    ("pair", &id.code),
                    ("interval", &minutes(r.interval)?.to_string()),
                ],
            )
            .await?;
        let bars = rows(pair(&v)?)?
            .iter()
            .map(|a| bar(seconds(&a[0])?, [&a[1], &a[2], &a[3], &a[4], &a[6]]))
            .collect::<Result<Vec<_>, _>>()?;
        recent_window(bars, r.before)
    }
}

mod stream;
