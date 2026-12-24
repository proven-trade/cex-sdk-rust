//! Kucoin spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "kucoin-spot";
    const URL: &'static str = "https://api.kucoin.com";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["code"] == "200000"
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/api/v2/symbols", &[]).await?;
        rows(&v["data"])?
            .iter()
            .filter(|a| a["enableTrading"] == true)
            .map(|a| {
                let mut p = t.pair(
                    text(&a["symbol"])?,
                    text(&a["baseCurrency"])?,
                    text(&a["quoteCurrency"])?,
                )?;
                p.min_qty = Some(num(&a["baseMinSize"])?);
                p.min_notional = a
                    .get("minFunds")
                    .filter(|v| !v.is_null())
                    .map(num)
                    .transpose()?;
                rules(p, num(&a["priceIncrement"])?, num(&a["baseIncrement"])?)
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t
            .get("/api/v1/market/orderbook/level1", &[("symbol", &id.code)])
            .await?;
        last(id, &v["data"]["price"], Some(ms(&v["data"]["time"])?))
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let n = if depth <= 20 { 20 } else { 100 };
        let v = t
            .get(
                &format!("/api/v1/market/orderbook/level2_{n}"),
                &[("symbol", &id.code)],
            )
            .await?;
        let a = &v["data"];
        book(id, &a["bids"], &a["asks"], Some(ms(&a["time"])?), None)
    }
    async fn trades(t: &Transport, id: &InstrumentId, _limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get("/api/v1/market/histories", &[("symbol", &id.code)])
            .await?;
        rows(&v["data"])?
            .iter()
            .map(|a| {
                trade(
                    id,
                    &a["tradeId"],
                    &a["price"],
                    &a["size"],
                    Timestamp(num::<i64>(&a["time"])? / 1_000_000),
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
            Interval::H1 => "1hour".into(),
            Interval::H4 => "4hour".into(),
            Interval::D1 => "1day".into(),
            Interval::W1 => "1week".into(),
            i => format!("{}min", minutes(i)?),
        };
        let end = (r.before.unwrap_or_else(|| t.now()).0 - 1) / 1000;
        let start = (end - r.limit.min(1500) as i64 * minutes(r.interval)? * 60).max(0);
        let v = t
            .get(
                "/api/v1/market/candles",
                &[
                    ("symbol", &id.code),
                    ("type", &unit),
                    ("startAt", &start.to_string()),
                    ("endAt", &end.to_string()),
                ],
            )
            .await?;
        rows(&v["data"])?
            .iter()
            .map(|a| bar(seconds(&a[0])?, [&a[1], &a[3], &a[4], &a[2], &a[5]]))
            .collect()
    }
}

mod stream;
