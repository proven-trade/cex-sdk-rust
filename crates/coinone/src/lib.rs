//! Coinone spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

fn path(kind: &str, id: &InstrumentId) -> Result<String, Error> {
    let base = id
        .code
        .strip_prefix("KRW-")
        .filter(|s| !s.is_empty() && s.chars().all(char::is_alphanumeric))
        .ok_or_else(|| Error::new(ErrorKind::Validation, "expected KRW-BASE"))?;
    Ok(format!("/public/v2/{kind}/KRW/{base}"))
}
fn check_pair(v: &Value, id: &InstrumentId) -> Result<(), Error> {
    let base = text(&v["target_currency"])?;
    let quote = text(&v["quote_currency"])?;
    if !format!("{quote}-{base}").eq_ignore_ascii_case(&id.code) {
        return Err(invalid());
    }
    Ok(())
}
impl Exchange for Api {
    const ID: &'static str = "coinone-spot";
    const URL: &'static str = "https://api.coinone.co.kr";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v["result"] == "success"
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/public/v2/markets/KRW", &[]).await?;
        rows(&v["markets"])?
            .iter()
            .filter(|a| a["trade_status"] == 1 && a["maintenance_status"] == 0)
            .map(|a| {
                let base = text(&a["target_currency"])?;
                let mut p = t.pair(&format!("KRW-{base}"), base, "KRW")?;
                p.min_qty = Some(num(&a["min_qty"])?);
                p.min_notional = Some(num(&a["min_order_amount"])?);
                rules(p, num(&a["price_unit"])?, num(&a["qty_unit"])?)
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t.get(&path("ticker_new", id)?, &[]).await?;
        let a = &v["tickers"][0];
        check_pair(a, id)?;
        last(id, &a["last"], Some(ms(&a["timestamp"])?))
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                &path("orderbook", id)?,
                &[("size", if depth <= 5 { "5" } else { "15" })],
            )
            .await?;
        check_pair(&v, id)?;
        book(
            id,
            &v["bids"],
            &v["asks"],
            Some(ms(&v["timestamp"])?),
            Some(("price", "qty")),
        )
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                &path("trades", id)?,
                &[(
                    "size",
                    match limit {
                        1..=10 => "10",
                        11..=50 => "50",
                        51..=100 => "100",
                        101..=150 => "150",
                        _ => "200",
                    },
                )],
            )
            .await?;
        check_pair(&v, id)?;
        rows(&v["transactions"])?
            .iter()
            .map(|a| {
                trade(
                    id,
                    &a["id"],
                    &a["price"],
                    &a["qty"],
                    ms(&a["timestamp"])?,
                    buyer_taker(&a["is_seller_maker"]),
                )
            })
            .collect()
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        let n = r.limit.min(500).to_string();
        let mut params = vec![("interval", interval(r.interval)?), ("size", &n)];
        let end = r.before.map(|b| (b.0 - 1).to_string());
        if let Some(end) = &end {
            params.push(("timestamp", end))
        }
        let v = t.get(&path("chart", id)?, &params).await?;
        rows(&v["chart"])?
            .iter()
            .map(|a| {
                bar(
                    ms(&a["timestamp"])?,
                    [
                        &a["open"],
                        &a["high"],
                        &a["low"],
                        &a["close"],
                        &a["target_volume"],
                    ],
                )
            })
            .collect()
    }
}

mod stream;
