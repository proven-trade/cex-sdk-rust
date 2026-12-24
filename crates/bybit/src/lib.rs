//! Bybit spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "bybit-spot";
    const URL: &'static str = "https://api.bybit.com";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["retCode"] == 0
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t
            .get("/v5/market/instruments-info", &[("category", "spot")])
            .await?;
        rows(&v["result"]["list"])?
            .iter()
            .filter(|a| a["status"] == "Trading")
            .map(|a| {
                let mut p = t.pair(
                    text(&a["symbol"])?,
                    text(&a["baseCoin"])?,
                    text(&a["quoteCoin"])?,
                )?;
                let lot = &a["lotSizeFilter"];
                p.min_qty = Some(num(&lot["minOrderQty"])?);
                p.min_notional = Some(num(&lot["minOrderAmt"])?);
                rules(
                    p,
                    num(&a["priceFilter"]["tickSize"])?,
                    num(&lot["basePrecision"])?,
                )
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t
            .get(
                "/v5/market/tickers",
                &[("category", "spot"), ("symbol", &id.code)],
            )
            .await?;
        let a = &v["result"]["list"][0];
        matches_symbol(&a["symbol"], id)?;
        last(id, &a["lastPrice"], None)
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                "/v5/market/orderbook",
                &[
                    ("category", "spot"),
                    ("symbol", &id.code),
                    ("limit", &depth.min(200).to_string()),
                ],
            )
            .await?;
        let a = &v["result"];
        matches_symbol(&a["s"], id)?;
        book(id, &a["b"], &a["a"], Some(ms(&a["ts"])?), None)
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/v5/market/recent-trade",
                &[
                    ("category", "spot"),
                    ("symbol", &id.code),
                    ("limit", &limit.min(60).to_string()),
                ],
            )
            .await?;
        rows(&v["result"]["list"])?
            .iter()
            .map(|a| {
                matches_symbol(&a["symbol"], id)?;
                trade(
                    id,
                    &a["execId"],
                    &a["price"],
                    &a["size"],
                    ms(&a["time"])?,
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
            Interval::D1 => "D".into(),
            Interval::W1 => "W".into(),
            i => minutes(i)?.to_string(),
        };
        let v = timed(
            t,
            "/v5/market/kline",
            &[
                ("category", "spot"),
                ("symbol", &id.code),
                ("interval", &unit),
                ("limit", &r.limit.min(1000).to_string()),
            ],
            "end",
            r.before,
        )
        .await?;
        matches_symbol(&v["result"]["symbol"], id)?;
        rows(&v["result"]["list"])?.iter().map(kline).collect()
    }
}

mod stream;
