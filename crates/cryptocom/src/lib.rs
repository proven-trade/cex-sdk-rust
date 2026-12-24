//! Cryptocom spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "cryptocom-spot";
    const URL: &'static str = "https://api.crypto.com/exchange/v1/public";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["code"] == 0
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/get-instruments", &[]).await?;
        rows(&v["result"]["data"])?
            .iter()
            .filter(|a| a["inst_type"] == "CCY_PAIR" && a["tradable"] == true)
            .map(|a| {
                let p = t.pair(
                    text(&a["symbol"])?,
                    text(&a["base_ccy"])?,
                    text(&a["quote_ccy"])?,
                )?;
                rules(p, num(&a["price_tick_size"])?, num(&a["qty_tick_size"])?)
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t
            .get("/get-tickers", &[("instrument_name", &id.code)])
            .await?;
        let a = &v["result"]["data"][0];
        matches_symbol(&a["i"], id)?;
        last(id, &a["a"], Some(ms(&a["t"])?))
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let n = match depth {
            1..=10 => "10",
            11..=20 => "20",
            _ => "50",
        };
        let v = t
            .get("/get-book", &[("instrument_name", &id.code), ("depth", n)])
            .await?;
        matches_symbol(&v["result"]["instrument_name"], id)?;
        let a = &v["result"]["data"][0];
        book(id, &a["bids"], &a["asks"], Some(ms(&a["t"])?), None)
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/get-trades",
                &[
                    ("instrument_name", &id.code),
                    ("count", &limit.min(150).to_string()),
                ],
            )
            .await?;
        rows(&v["result"]["data"])?
            .iter()
            .map(|a| {
                matches_symbol(&a["i"], id)?;
                trade(id, &a["d"], &a["p"], &a["q"], ms(&a["t"])?, side(&a["s"]))
            })
            .collect()
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        let unit = match r.interval {
            Interval::M3 => return Err(unsupported()),
            Interval::D1 => "1D",
            Interval::W1 => "7D",
            i => interval(i)?,
        };
        let v = timed(
            t,
            "/get-candlestick",
            &[
                ("instrument_name", &id.code),
                ("timeframe", unit),
                ("count", &r.limit.min(300).to_string()),
            ],
            "end_ts",
            r.before,
        )
        .await?;
        rows(&v["result"]["data"])?
            .iter()
            .map(|a| bar(ms(&a["t"])?, [&a["o"], &a["h"], &a["l"], &a["c"], &a["v"]]))
            .collect()
    }
}

mod stream;
