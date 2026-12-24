use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://stream.bybit.com/v5/public/spot";
    const PING: Option<&'static str> = Some(r#"{"op":"ping"}"#);
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut args = Vec::new();
        for s in symbols {
            for &c in channels {
                let name = topic(c, "orderbook.1", "publicTrade")?;
                args.push(format!("{name}.{s}"));
            }
        }
        if args.len() > 10 {
            return Err(refused());
        }
        Ok(vec![json!({"op":"subscribe","args":args})])
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["success"] == false {
            return Err(refused());
        }
        if v["op"] == "ping" || v["op"] == "pong" {
            return Ok(());
        }
        if v["op"] == "subscribe" && v["success"] == true {
            feed.confirm_all();
            return Ok(());
        }
        let (ch, code) = text(&v["topic"])?.rsplit_once('.').ok_or_else(invalid)?;
        let id = feed.id(code)?;
        let d = &v["data"];
        match ch {
            "orderbook.1" if v["type"] == "snapshot" => {
                matches_symbol(&d["s"], &id)?;
                feed.book(book(&id, &d["b"], &d["a"], Some(ms(&v["ts"])?), None)?)
            }
            "publicTrade" => {
                for a in rows(d)? {
                    matches_symbol(&a["s"], &id)?;
                    feed.trade(trade(
                        &id,
                        &a["i"],
                        &a["p"],
                        &a["v"],
                        ms(&a["T"])?,
                        side(&a["S"]),
                    )?)?;
                }
                Ok(())
            }
            _ => Err(invalid()),
        }
    }
}
