//! Common /api/v3 market data format.
use crate::{Transport, wire::*};
use cex_core::*;
/// Single symbol price.
pub async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
    let v = t
        .get("/api/v3/ticker/price", &[("symbol", &id.code)])
        .await?;
    matches_symbol(&v["symbol"], id)?;
    last(id, &v["price"], None)
}
/// Limited depth snapshot.
pub async fn snapshot(t: &Transport, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
    let v = t
        .get(
            "/api/v3/depth",
            &[("symbol", &id.code), ("limit", &depth.min(100).to_string())],
        )
        .await?;
    book(id, &v["bids"], &v["asks"], None, None)
}
/// Executions tagged by whether the buyer made the market.
pub async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
    let v = t
        .get(
            "/api/v3/trades",
            &[("symbol", &id.code), ("limit", &limit.min(500).to_string())],
        )
        .await?;
    rows(&v)?
        .iter()
        .map(|a| {
            let taker = a["isBuyerMaker"]
                .as_bool()
                .map(|maker| if maker { Side::Sell } else { Side::Buy });
            trade(id, &a["id"], &a["price"], &a["qty"], ms(&a["time"])?, taker)
        })
        .collect()
}
/// Price bars.
pub async fn candles(
    t: &Transport,
    id: &InstrumentId,
    r: CandleRequest,
    unit: &str,
) -> Result<Vec<Candle>, Error> {
    let v = timed(
        t,
        "/api/v3/klines",
        &[
            ("symbol", &id.code),
            ("interval", unit),
            ("limit", &r.limit.min(500).to_string()),
        ],
        "endTime",
        r.before,
    )
    .await?;
    rows(&v)?.iter().map(kline).collect()
}
