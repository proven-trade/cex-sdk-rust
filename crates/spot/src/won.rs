//! Shared v1 quotation format with quote-first market codes.
use crate::{Transport, wire::*};
use cex_core::*;

mod orders;
mod signed;

/// The two versions differ in signing, order fields and the KRW tick table.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// Upbit API v1.
    Upbit,
    /// Bithumb v1 queries and v2 order entry.
    Bithumb,
}
/// Quote-first exchanges using the Korean won API family.
pub trait Krw: crate::Exchange {
    /// Exchange wire protocol.
    const API: Protocol;
}

impl Protocol {
    // https://docs.upbit.com/kr/docs/krw-market-info
    // https://support.bithumb.com/hc/ko/articles/51036972377241
    fn ticks(self) -> TickTable {
        let mut bands = match self {
            Self::Upbit => vec![
                ("0", "0.00000001"),
                ("0.00001", "0.0000001"),
                ("0.0001", "0.000001"),
                ("0.001", "0.00001"),
                ("0.01", "0.0001"),
                ("0.1", "0.001"),
                ("1", "0.01"),
                ("10", "0.1"),
            ],
            Self::Bithumb => vec![("0", "0.0001"), ("1", "0.001"), ("10", "0.01")],
        };
        bands.extend([
            ("100", "1"),
            ("5000", "5"),
            ("10000", "10"),
            ("50000", "50"),
            ("100000", "100"),
            ("500000", "500"),
            ("1000000", "1000"),
        ]);
        TickTable::new(
            bands
                .into_iter()
                .map(|(p, t)| (p.parse().unwrap(), t.parse().unwrap()))
                .collect(),
        )
        .unwrap()
    }

    fn apply(self, mut pair: SpotInstrument) -> SpotInstrument {
        if pair.quote == "KRW" {
            pair.step = Some("0.00000001".parse().unwrap());
            pair.ticks = Some(self.ticks());
            pair.min_notional = Some(Money::new(5000.into()));
            if self == Self::Bithumb {
                pair.limits.max_notional = Some(Money::new(5_000_000_000_u64.into()));
            }
        }
        pair
    }
}

/// Currency pairs with published KRW rules. Non-KRW rules remain unknown.
pub async fn catalog(t: &Transport, api: Protocol) -> Result<Vec<SpotInstrument>, Error> {
    let v = t.get("/v1/market/all", &[]).await?;
    rows(&v)?
        .iter()
        .map(|a| {
            let code = text(&a["market"])?;
            let (quote, base) = code.split_once('-').ok_or_else(invalid)?;
            t.pair(code, base, quote).map(|pair| api.apply(pair))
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
    decode_book(id, a)
}

pub(crate) fn decode_book(id: &InstrumentId, a: &serde_json::Value) -> Result<OrderBook, Error> {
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

impl<E: Krw> crate::stream::Streaming for E {
    const WS: &'static str = match E::API {
        Protocol::Upbit => "wss://api.upbit.com/websocket/v1",
        Protocol::Bithumb => "wss://ws-api.bithumb.com/websocket/v1",
    };
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<serde_json::Value>, Error> {
        use serde_json::json;
        let mut args = vec![json!({"ticket":uuid::Uuid::new_v4().to_string()})];
        for c in channels {
            let name = match c {
                MarketChannel::Book => "orderbook",
                MarketChannel::Trades => "trade",
                _ => return Err(crate::stream::refused()),
            };
            args.push(json!({"type":name,"codes":symbols}));
        }
        args.push(json!({"format":"DEFAULT"}));
        Ok(vec![serde_json::Value::Array(args)])
    }
    fn message(feed: &mut crate::stream::Feed, v: &serde_json::Value) -> Result<(), Error> {
        if v.get("error").is_some() {
            return Err(crate::stream::refused());
        }
        if v["status"] == "UP" {
            return Ok(());
        }
        let id = feed.id(text(&v["code"])?)?;
        match text(&v["type"])? {
            "orderbook" => feed.book(decode_book(&id, v)?),
            "trade" => feed.trade(trade(
                &id,
                &v["sequential_id"],
                &v["trade_price"],
                &v["trade_volume"],
                ms(&v["trade_timestamp"])?,
                side(&v["ask_bid"]),
            )?),
            _ => Err(invalid()),
        }
    }
}
