use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://x-push-spot.kucoin.com";
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut frames = vec![];
        for s in symbols {
            for &c in channels {
                let channel = topic(c, "obu", "trade")?;
                let mut frame = json!({"id":(frames.len()+1).to_string(),"action":"SUBSCRIBE","channel":channel,"tradeType":"SPOT","symbol":s});
                if c == MarketChannel::Book {
                    frame["depth"] = json!("5");
                }
                frames.push(frame);
            }
        }
        Ok(frames)
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["message"] == "welcome" || v["type"] == "pong" {
            return Ok(());
        }
        if v["result"] == false {
            return Err(refused());
        }
        if v["result"] == true {
            return feed.confirm_request(num(&v["id"])?);
        }
        let d = &v["d"];
        let id = feed.id(text(&d["s"])?)?;
        let time = Timestamp(num::<i64>(&d["M"])? / 1_000_000);
        match text(&v["T"])? {
            "obu.SPOT" if v["dp"] == "5" && v["t"] == "snapshot" => {
                feed.book(book(&id, &d["b"], &d["a"], Some(time), None)?)
            }
            "trade.SPOT" => {
                feed.trade(trade(&id, &d["ti"], &d["p"], &d["q"], time, side(&d["S"]))?)
            }
            _ => Err(invalid()),
        }
    }
}
