//! Korbit spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "korbit-spot";
    const URL: &'static str = "https://api.digitalx.miraeasset.com";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["success"] == true
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/v2/currencyPairs", &[]).await?;
        rows(&v["data"])?
            .iter()
            .filter(|a| a["status"] == "launched")
            .map(|a| {
                let mut p = t.pair(
                    text(&a["symbol"])?,
                    text(&a["baseCurrency"])?,
                    text(&a["quoteCurrency"])?,
                )?;
                p.min_notional = Some(num(&a["minOrderValue"])?);
                Ok(p)
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t.get("/v2/tickers", &[("symbol", &id.code)]).await?;
        let a = &v["data"][0];
        matches_symbol(&a["symbol"], id)?;
        last(id, &a["close"], Some(ms(&a["lastTradedAt"])?))
    }
    async fn book(t: &Transport, id: &InstrumentId, _depth: usize) -> Result<OrderBook, Error> {
        let v = t.get("/v2/orderbook", &[("symbol", &id.code)]).await?;
        let a = &v["data"];
        book(
            id,
            &a["bids"],
            &a["asks"],
            Some(ms(&a["timestamp"])?),
            Some(("price", "qty")),
        )
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/v2/trades",
                &[("symbol", &id.code), ("limit", &limit.min(500).to_string())],
            )
            .await?;
        rows(&v["data"])?
            .iter()
            .map(|a| {
                trade(
                    id,
                    &a["tradeId"],
                    &a["price"],
                    &a["qty"],
                    ms(&a["timestamp"])?,
                    buyer_taker(&a["isBuyerTaker"]),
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
            Interval::M3 => return Err(unsupported()),
            Interval::D1 => "1D".into(),
            Interval::W1 => "1W".into(),
            i => minutes(i)?.to_string(),
        };
        let n = r.limit.min(200).to_string();
        let mut params = vec![
            ("interval", unit.as_str()),
            ("symbol", &id.code),
            ("limit", &n),
        ];
        let end = r.before.map(|b| (b.0 - 1).to_string());
        if let Some(end) = &end {
            params.push(("end", end))
        }
        let v = t.get("/v2/candles", &params).await?;
        rows(&v["data"])?
            .iter()
            .map(|a| {
                bar(
                    ms(&a["timestamp"])?,
                    [&a["open"], &a["high"], &a["low"], &a["close"], &a["volume"]],
                )
            })
            .collect()
    }
}

mod stream;
