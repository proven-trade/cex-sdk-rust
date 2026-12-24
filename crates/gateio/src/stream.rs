use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://api.gateio.ws/ws/v4/";
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        now: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut frames = vec![];
        for s in symbols {
            for &c in channels {
                let channel = topic(c, "spot.order_book", "spot.trades")?;
                let payload = if c == MarketChannel::Book {
                    json!([s, "5", "100ms"])
                } else {
                    json!([s])
                };
                frames.push(json!({"time":now.0/1000,"channel":channel,"event":"subscribe","payload":payload}));
            }
        }
        Ok(frames)
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if !v["error"].is_null() {
            return Err(refused());
        }
        let ch = text(&v["channel"])?;
        let a = &v["result"];
        if v["event"] == "subscribe" {
            if a["status"] != "success" {
                return Err(refused());
            }
            let id = feed.id(text(&v["payload"][0])?)?;
            return feed.confirm(
                &id,
                match ch {
                    "spot.trades" => MarketChannel::Trades,
                    "spot.order_book" => MarketChannel::Book,
                    _ => return Err(invalid()),
                },
            );
        }
        match ch {
            "spot.trades" => {
                let id = feed.id(text(&a["currency_pair"])?)?;
                let time: Price = num(&a["create_time_ms"])?;
                feed.trade(trade(
                    &id,
                    &a["id"],
                    &a["price"],
                    &a["amount"],
                    Timestamp(time.get().trunc().try_into().map_err(|_| invalid())?),
                    side(&a["side"]),
                )?)
            }
            "spot.order_book" => {
                let id = feed.id(text(&a["s"])?)?;
                feed.book(book(&id, &a["bids"], &a["asks"], Some(ms(&a["t"])?), None)?)
            }
            _ => Err(invalid()),
        }
    }
}
