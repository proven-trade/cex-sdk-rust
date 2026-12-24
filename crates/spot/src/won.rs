//! Shared v1 quotation format with quote-first market codes.
use crate::{Transport, wire::*};
use cex_core::*;

/// Currency pairs. The public list does not publish lot sizes.
pub async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
    let v = t.get("/v1/market/all", &[]).await?;
    rows(&v)?
        .iter()
        .map(|a| {
            let code = text(&a["market"])?;
            let (quote, base) = code.split_once('-').ok_or_else(invalid)?;
            t.pair(code, base, quote)
        })
        .collect()
}
/// Single-market ticker.
pub async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
    let v = t.get("/v1/ticker", &[("markets", &id.code)]).await?;
    let a = &v[0];
    matches_symbol(&a["market"], id)?;
    last(id, &a["trade_price"], Some(ms(&a["trade_timestamp"])?))
}
/// Paired bid and ask levels.
pub async fn snapshot(t: &Transport, id: &InstrumentId) -> Result<OrderBook, Error> {
    let v = t.get("/v1/orderbook", &[("markets", &id.code)]).await?;
    let a = &v[0];
    matches_symbol(&a["market"], id)?;
    let units = rows(&a["orderbook_units"])?;
    let levels = |px: &str, qty: &str| {
        units
            .iter()
            .map(|l| {
                Ok(Level {
                    price: num(&l[px])?,
                    qty: num(&l[qty])?,
                })
            })
            .collect::<Result<Vec<_>, Error>>()
    };
    Ok(OrderBook {
        instrument: id.clone(),
        bids: levels("bid_price", "bid_size")?,
        asks: levels("ask_price", "ask_size")?,
        time: Some(ms(&a["timestamp"])?),
    })
}
/// Public executions.
pub async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
    let v = t
        .get(
            "/v1/trades/ticks",
            &[("market", &id.code), ("count", &limit.min(200).to_string())],
        )
        .await?;
    rows(&v)?
        .iter()
        .map(|a| {
            matches_symbol(&a["market"], id)?;
            trade(
                id,
                &a["sequential_id"],
                &a["trade_price"],
                &a["trade_volume"],
                ms(&a["timestamp"])?,
                side(&a["ask_bid"]),
            )
        })
        .collect()
}
/// Candles. The response timestamp is the last update, not the opening time.
pub async fn candles(
    t: &Transport,
    id: &InstrumentId,
    r: CandleRequest,
    format_cutoff: fn(Timestamp) -> Result<String, Error>,
) -> Result<Vec<Candle>, Error> {
    let suffix = match r.interval {
        Interval::D1 => "days".into(),
        Interval::W1 => "weeks".into(),
        i => format!("minutes/{}", minutes(i)?),
    };
    let count = r.limit.min(200).to_string();
    let mut params = vec![("market", id.code.as_str()), ("count", &count)];
    let to = r.before.map(format_cutoff).transpose()?;
    if let Some(to) = &to {
        params.push(("to", to))
    }
    let v = t.get(&format!("/v1/candles/{suffix}"), &params).await?;
    rows(&v)?
        .iter()
        .map(|a| {
            matches_symbol(&a["market"], id)?;
            bar(
                iso(&a["candle_date_time_utc"])?,
                [
                    &a["opening_price"],
                    &a["high_price"],
                    &a["low_price"],
                    &a["trade_price"],
                    &a["candle_acc_trade_volume"],
                ],
            )
        })
        .collect()
}
