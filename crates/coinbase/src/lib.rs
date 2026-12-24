//! Coinbase spot markets.

use cex_core::*;
pub use cex_spot::Config;
use cex_spot::{Client, Exchange, Transport, wire::*};
use serde_json::Value;

/// Public spot market client.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;

impl Exchange for Api {
    const ID: &'static str = "coinbase-spot";
    const URL: &'static str = "https://api.coinbase.com/api/v3/brokerage/market";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v.get("error").is_none()
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        let mut all = Vec::new();
        let mut offset = 0;
        loop {
            let v = t
                .get(
                    "/products",
                    &[
                        ("product_type", "SPOT"),
                        ("limit", "1000"),
                        ("offset", &offset.to_string()),
                    ],
                )
                .await?;
            let page = rows(&v["products"])?;
            for a in page.iter().filter(|a| {
                a["product_type"] == "SPOT"
                    && a["status"] == "online"
                    && a["trading_disabled"] == false
                    && a["is_disabled"] == false
                    && a["cancel_only"] == false
            }) {
                let mut p = t.pair(
                    text(&a["product_id"])?,
                    text(&a["base_currency_id"])?,
                    text(&a["quote_currency_id"])?,
                )?;
                p.min_qty = Some(num(&a["base_min_size"])?);
                p.min_notional = Some(num(&a["quote_min_size"])?);
                all.push(rules(
                    p,
                    num(&a["price_increment"])?,
                    num(&a["base_increment"])?,
                )?);
            }
            if v["pagination"]["has_next"] != true {
                return Ok(all);
            }
            if page.is_empty() || offset >= 100_000 {
                return Err(invalid());
            }
            offset += page.len();
        }
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = t.get(&format!("/products/{}", id.code), &[]).await?;
        matches_symbol(&v["product_id"], id)?;
        if v["product_type"] != "SPOT" {
            return Err(Error::unsupported("expected a spot product"));
        }
        last(id, &v["price"], None)
    }
    async fn book(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        let v = t
            .get(
                "/product_book",
                &[
                    ("product_id", &id.code),
                    ("limit", &depth.min(100).to_string()),
                ],
            )
            .await?;
        let a = &v["pricebook"];
        matches_symbol(&a["product_id"], id)?;
        book(
            id,
            &a["bids"],
            &a["asks"],
            Some(iso(&a["time"])?),
            Some(("price", "size")),
        )
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let v = t
            .get(
                &format!("/products/{}/ticker", id.code),
                &[("limit", &limit.min(100).to_string())],
            )
            .await?;
        rows(&v["trades"])?
            .iter()
            .map(|a| {
                matches_symbol(&a["product_id"], id)?;
                trade(
                    id,
                    &a["trade_id"],
                    &a["price"],
                    &a["size"],
                    iso(&a["time"])?,
                    None,
                )
            })
            .collect()
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        use Interval::*;
        let granularity = match r.interval {
            M1 => "ONE_MINUTE",
            M5 => "FIVE_MINUTE",
            M15 => "FIFTEEN_MINUTE",
            M30 => "THIRTY_MINUTE",
            H1 => "ONE_HOUR",
            H4 => "FOUR_HOUR",
            D1 => "ONE_DAY",
            _ => return Err(unsupported()),
        };
        let n = r.limit.min(350) as i64;
        let end = (r.before.unwrap_or_else(|| t.now()).0 - 1) / 1000;
        let start = (end - n * minutes(r.interval)? * 60).max(0);
        let v = t
            .get(
                &format!("/products/{}/candles", id.code),
                &[
                    ("granularity", granularity),
                    ("start", &start.to_string()),
                    ("end", &end.to_string()),
                    ("limit", &n.to_string()),
                ],
            )
            .await?;
        rows(&v["candles"])?
            .iter()
            .map(|a| {
                bar(
                    seconds(&a["start"])?,
                    [&a["open"], &a["high"], &a["low"], &a["close"], &a["volume"]],
                )
            })
            .collect()
    }
}

mod stream;
