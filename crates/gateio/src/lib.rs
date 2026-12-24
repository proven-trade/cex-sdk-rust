//! Gateio spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "gateio-spot";
    const URL: &'static str = "https://api.gateio.ws/api/v4/spot";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v.get("label").is_none()
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let v = t.get("/currency_pairs", &[]).await?;
        rows(&v)?
            .iter()
            .filter(|a| a["trade_status"] == "tradable")
            .map(|a| {
                let mut p = t.pair(text(&a["id"])?, text(&a["base"])?, text(&a["quote"])?)?;
                p.min_qty = a.get("min_base_amount").map(num).transpose()?;
                p.min_notional = a.get("min_quote_amount").map(num).transpose()?;
                rules(
                    p,
                    Price::new(unit(&a["precision"])?),
                    Qty::new(unit(&a["amount_precision"])?),
                )
            })
            .collect()
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t.get("/tickers", &[("currency_pair", &id.code)]).await?;
        matches_symbol(&v[0]["currency_pair"], id)?;
        last(id, &v[0]["last"], None)
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                "/order_book",
                &[
                    ("currency_pair", &id.code),
                    ("limit", &depth.min(100).to_string()),
                ],
            )
            .await?;
        book(id, &v["bids"], &v["asks"], Some(ms(&v["update"])?), None)
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                "/trades",
                &[
                    ("currency_pair", &id.code),
                    ("limit", &limit.min(1000).to_string()),
                ],
            )
            .await?;
        rows(&v)?
            .iter()
            .map(|a| {
                matches_symbol(&a["currency_pair"], id)?;
                let timestamp = scalar(&a["create_time_ms"])?;
                let millis = timestamp
                    .split('.')
                    .next()
                    .ok_or_else(invalid)?
                    .parse()
                    .map_err(|_| invalid())?;
                trade(
                    id,
                    &a["id"],
                    &a["price"],
                    &a["amount"],
                    Timestamp(millis),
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
            Interval::M3 => return Err(unsupported()),
            Interval::W1 => "7d",
            i => interval(i)?,
        };
        let n = r.limit.min(1000);
        let mut params = vec![("currency_pair", id.code.as_str()), ("interval", unit)];
        let (start, end, count);
        if let Some(b) = r.before {
            let to = (b.0 - 1) / 1000;
            start = (to - n as i64 * minutes(r.interval)? * 60 + 1)
                .max(0)
                .to_string();
            end = to.to_string();
            params.extend([("from", start.as_str()), ("to", end.as_str())])
        } else {
            count = n.to_string();
            params.push(("limit", &count))
        }
        let v = t.get("/candlesticks", &params).await?;
        rows(&v)?
            .iter()
            .map(|a| bar(seconds(&a[0])?, [&a[5], &a[3], &a[4], &a[2], &a[6]]))
            .collect()
    }
}

mod stream;
