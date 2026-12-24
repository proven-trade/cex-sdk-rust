use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://ws.bitget.com/v2/ws/public";
    const PING: Option<&'static str> = Some("ping");
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut args = vec![];
        for s in symbols {
            for &c in channels {
                let channel = topic(c, "books5", "trade")?;
                args.push(json!({"channel":channel,"instType":"SPOT","instId":s}));
            }
        }
        Ok(vec![json!({"op":"subscribe","args":args})])
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["event"] == "error" {
            return Err(refused());
        }
        if v["event"] == "notice" {
            return Ok(());
        }
        let id = feed.id(text(&v["arg"]["instId"])?)?;
        let c = match text(&v["arg"]["channel"])? {
            "books5" => MarketChannel::Book,
            "trade" => MarketChannel::Trades,
            _ => return Err(invalid()),
        };
        if v["event"] == "subscribe" {
            return feed.confirm(&id, c);
        }
        for a in rows(&v["data"])? {
            if c == MarketChannel::Book {
                if v["action"] != "snapshot" {
                    return Err(invalid());
                }
                feed.book(book(
                    &id,
                    &a["bids"],
                    &a["asks"],
                    Some(ms(&a["ts"])?),
                    None,
                )?)?;
            } else {
                feed.trade(trade(
                    &id,
                    &a["tradeId"],
                    &a["price"],
                    &a["size"],
                    ms(&a["ts"])?,
                    side(&a["side"]),
                )?)?;
            }
        }
        Ok(())
    }
}
