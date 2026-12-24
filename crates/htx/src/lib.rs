//! Htx spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "htx-spot";
    const URL: &'static str = "https://api.huobi.pro";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["status"] == "ok"
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/v1/settings/common/market-symbols", &[]).await?;
        rows(&v["data"])?
            .iter()
            .filter(|a| a["state"] == "online")
            .map(|a| {
                let mut p = t.pair(text(&a["symbol"])?, text(&a["bc"])?, text(&a["qc"])?)?;
                p.min_qty = Some(num(&a["lominoa"])?);
                p.min_notional = Some(num(&a["minov"])?);
                rules(p, Price::new(unit(&a["pp"])?), Qty::new(unit(&a["ap"])?))
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t
            .get("/market/detail/merged", &[("symbol", &id.code)])
            .await?;
        last(id, &v["tick"]["close"], Some(ms(&v["ts"])?))
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                "/market/depth",
                &[
                    ("symbol", &id.code),
                    ("type", "step0"),
                    ("depth", if depth <= 5 { "5" } else { "20" }),
                ],
            )
            .await?;
        book(
            id,
            &v["tick"]["bids"],
            &v["tick"]["asks"],
            Some(ms(&v["ts"])?),
            None,
        )
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/market/history/trade",
                &[("symbol", &id.code), ("size", &limit.min(2000).to_string())],
            )
            .await?;
        let mut trades = vec![];
        for group in rows(&v["data"])? {
            for a in rows(&group["data"])? {
                trades.push(trade(
                    id,
                    &a["trade-id"],
                    &a["price"],
                    &a["amount"],
                    ms(&a["ts"])?,
                    side(&a["direction"]),
                )?);
            }
        }
        Ok(trades)
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        let unit = match r.interval {
            Interval::M3 => return Err(unsupported()),
            Interval::H4 => "4hour".into(),
            Interval::D1 => "1day".into(),
            Interval::W1 => "1week".into(),
            i => format!("{}min", minutes(i)?),
        };
        let v = t
            .get(
                "/market/history/kline",
                &[
                    ("symbol", &id.code),
                    ("period", &unit),
                    (
                        "size",
                        &if r.before.is_some() {
                            2000
                        } else {
                            r.limit.min(2000)
                        }
                        .to_string(),
                    ),
                ],
            )
            .await?;
        let bars = rows(&v["data"])?
            .iter()
            .map(|a| {
                bar(
                    seconds(&a["id"])?,
                    [&a["open"], &a["high"], &a["low"], &a["close"], &a["amount"]],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        recent_window(bars, r.before)
    }
}

mod stream;
