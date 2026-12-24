use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use prost::Message;
use serde_json::json;
// Wire tags from https://github.com/mexcdevelop/websocket-proto.
// The public feed subscribes to exactly these two message bodies.
#[derive(Message)]
struct Envelope {
    #[prost(string, tag = "1")]
    channel: String,
    #[prost(string, tag = "3")]
    symbol: String,
    #[prost(int64, optional, tag = "6")]
    sent: Option<i64>,
    #[prost(message, optional, tag = "303")]
    book: Option<Depth>,
    #[prost(message, optional, tag = "314")]
    trades: Option<Deals>,
}
#[derive(Message)]
struct Depth {
    #[prost(message, repeated, tag = "1")]
    asks: Vec<Quote>,
    #[prost(message, repeated, tag = "2")]
    bids: Vec<Quote>,
}
#[derive(Message)]
struct Quote {
    #[prost(string, tag = "1")]
    price: String,
    #[prost(string, tag = "2")]
    qty: String,
}
#[derive(Message)]
struct Deals {
    #[prost(message, repeated, tag = "1")]
    trades: Vec<Deal>,
}
#[derive(Message)]
struct Deal {
    #[prost(string, tag = "1")]
    price: String,
    #[prost(string, tag = "2")]
    qty: String,
    #[prost(int32, tag = "3")]
    side: i32,
    #[prost(int64, tag = "4")]
    time: i64,
    #[prost(string, optional, tag = "5")]
    id: Option<String>,
}
impl Streaming for Api {
    const WS: &'static str = "wss://wbs-api.mexc.com/ws";
    const PING: Option<&'static str> = Some(r#"{"method":"PING"}"#);
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut params = vec![];
        for s in symbols {
            for &c in channels {
                let ch = topic(c, "limit.depth", "aggre.deals")?;
                let suffix = if c == MarketChannel::Book {
                    format!("{s}@5")
                } else {
                    format!("100ms@{s}")
                };
                params.push(format!("spot@public.{ch}.v3.api.pb@{suffix}"));
            }
        }
        if params.len() > 30 {
            return Err(refused());
        }
        Ok(vec![
            json!({"method":"SUBSCRIPTION","id":1,"params":params}),
        ])
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["msg"] == "PONG" {
            return Ok(());
        }
        if v["code"] != 0 || v["id"] != 1 {
            return Err(refused());
        }
        feed.confirm_all();
        Ok(())
    }
    fn binary(feed: &mut Feed, bytes: &[u8]) -> Result<(), Error> {
        let frame = Envelope::decode(bytes).map_err(|_| invalid())?;
        let id = feed.id(&frame.symbol)?;
        match (frame.book, frame.trades) {
            (Some(d), None)
                if frame.channel == format!("spot@public.limit.depth.v3.api.pb@{}@5", id.code) =>
            {
                let levels = |rows: Vec<Quote>| {
                    rows.into_iter()
                        .map(|row| {
                            Ok(Level {
                                price: row.price.parse().map_err(|_| invalid())?,
                                qty: row.qty.parse().map_err(|_| invalid())?,
                            })
                        })
                        .collect::<Result<Vec<_>, Error>>()
                };
                feed.book(OrderBook {
                    instrument: id,
                    asks: levels(d.asks)?,
                    bids: levels(d.bids)?,
                    time: frame.sent.map(Timestamp),
                })
            }
            (None, Some(data))
                if frame.channel
                    == format!("spot@public.aggre.deals.v3.api.pb@100ms@{}", id.code) =>
            {
                for row in data.trades {
                    feed.trade(Trade {
                        instrument: id.clone(),
                        id: row.id.filter(|id| !id.is_empty()),
                        price: row.price.parse().map_err(|_| invalid())?,
                        qty: row.qty.parse().map_err(|_| invalid())?,
                        time: Timestamp(row.time),
                        taker: match row.side {
                            1 => Some(Side::Buy),
                            2 => Some(Side::Sell),
                            _ => None,
                        },
                    })?;
                }
                Ok(())
            }
            _ => Err(invalid()),
        }
    }
}
