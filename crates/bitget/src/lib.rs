//! Bitget spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "bitget-spot";
    const URL: &'static str = "https://api.bitget.com";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["code"] == "00000"
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t
            .get("/api/v3/market/instruments", &[("category", "SPOT")])
            .await?;
        rows(&v["data"])?
            .iter()
            .filter(|a| a["status"] == "online" && a["instrumentType"] != "stock")
            .map(|a| {
                let mut p = t.pair(
                    text(&a["symbol"])?,
                    text(&a["baseCoin"])?,
                    text(&a["quoteCoin"])?,
                )?;
                p.min_notional = Some(num(&a["minOrderAmount"])?);
                rules(
                    p,
                    Price::new(unit(&a["pricePrecision"])?),
                    Qty::new(unit(&a["quantityPrecision"])?),
                )
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t
            .get(
                "/api/v3/market/tickers",
                &[("category", "SPOT"), ("symbol", &id.code)],
            )
            .await?;
        let a = &v["data"][0];
        matches_symbol(&a["symbol"], id)?;
        last(id, &a["lastPrice"], Some(ms(&a["ts"])?))
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                "/api/v3/market/orderbook",
                &[
                    ("category", "SPOT"),
                    ("symbol", &id.code),
                    ("limit", &depth.min(100).to_string()),
                ],
            )
            .await?;
        let a = &v["data"];
        book(id, &a["b"], &a["a"], Some(ms(&a["ts"])?), None)
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/api/v3/market/fills",
                &[
                    ("category", "SPOT"),
                    ("symbol", &id.code),
                    ("limit", &limit.min(100).to_string()),
                ],
            )
            .await?;
        rows(&v["data"])?
            .iter()
            .map(|a| {
                trade(
                    id,
                    &a["execId"],
                    &a["price"],
                    &a["size"],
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
            Interval::D1 => "1D",
            Interval::W1 => return Err(unsupported()),
            i => interval(i)?,
        };
        let v = timed(
            t,
            "/api/v3/market/candles",
            &[
                ("category", "SPOT"),
                ("symbol", &id.code),
                ("interval", unit),
                ("limit", &r.limit.min(200).to_string()),
            ],
            "endTime",
            r.before,
        )
        .await?;
        rows(&v["data"])?.iter().map(kline).collect()
    }
}

mod stream;
