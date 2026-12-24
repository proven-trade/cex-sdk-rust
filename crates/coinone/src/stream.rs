use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://stream.coinone.co.kr";
    const PING: Option<&'static str> = Some(r#"{"request_type":"PING"}"#);
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut frames = vec![];
        for s in symbols {
            let (quote, base) = s.split_once('-').ok_or_else(refused)?;
            for &c in channels {
                let channel = topic(c, "ORDERBOOK", "TRADE")?;
                frames.push(json!({"request_type":"SUBSCRIBE","channel":channel,"topic":{"quote_currency":quote,"target_currency":base}}));
            }
        }
        Ok(frames)
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        let ack = match text(&v["response_type"])? {
            "CONNECTED" | "PONG" => return Ok(()),
            "ERROR" => return Err(refused()),
            "SUBSCRIBED" => true,
            "DATA" => false,
            _ => return Err(invalid()),
        };
        let a = &v["data"];
        let id = feed.id(&format!(
            "{}-{}",
            text(&a["quote_currency"])?,
            text(&a["target_currency"])?
        ))?;
        match text(&v["channel"])? {
            "ORDERBOOK" if ack => feed.confirm(&id, MarketChannel::Book),
            "TRADE" if ack => feed.confirm(&id, MarketChannel::Trades),
            "ORDERBOOK" => feed.book(book(
                &id,
                &a["bids"],
                &a["asks"],
                Some(ms(&a["timestamp"])?),
                Some(("price", "qty")),
            )?),
            "TRADE" => feed.trade(trade(
                &id,
                &a["id"],
                &a["price"],
                &a["qty"],
                ms(&a["timestamp"])?,
                buyer_taker(&a["is_seller_maker"]),
            )?),
            _ => Err(invalid()),
        }
    }
}
