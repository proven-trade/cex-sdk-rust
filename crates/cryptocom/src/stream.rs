use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://stream.crypto.com/exchange/v1/market";
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut names = vec![];
        for s in symbols {
            for &c in channels {
                let name = topic(c, "book", "trade")?;
                let suffix = if c == MarketChannel::Book { ".10" } else { "" };
                names.push(format!("{name}.{s}{suffix}"));
            }
        }
        let mut params = json!({"channels":names});
        if channels.contains(&MarketChannel::Book) {
            params["book_subscription_type"] = json!("SNAPSHOT");
        }
        Ok(vec![json!({"id":1,"method":"subscribe","params":params})])
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["method"] == "public/heartbeat" {
            feed.reply(json!({"id":v["id"],"method":"public/respond-heartbeat"}));
            return Ok(());
        }
        if num::<i64>(&v["code"])? != 0 {
            return Err(refused());
        }
        if let Some(ch) = v["channel"].as_str() {
            let (name, s) = ch.split_once('.').ok_or_else(invalid)?;
            let (symbol, c) = match name {
                "book" => (
                    s.strip_suffix(".10").ok_or_else(invalid)?,
                    MarketChannel::Book,
                ),
                "trade" => (s, MarketChannel::Trades),
                _ => return Err(invalid()),
            };
            return feed.confirm(&feed.id(symbol)?, c);
        }
        let r = &v["result"];
        let id = feed.id(text(&r["instrument_name"])?)?;
        for a in rows(&r["data"])? {
            match text(&r["channel"])? {
                "book" => {
                    feed.book(book(&id, &a["bids"], &a["asks"], Some(ms(&a["t"])?), None)?)?
                }
                "trade" => {
                    matches_symbol(&a["i"], &id)?;
                    feed.trade(trade(
                        &id,
                        &a["d"],
                        &a["p"],
                        &a["q"],
                        ms(&a["t"])?,
                        side(&a["s"]),
                    )?)?;
                }
                _ => return Err(invalid()),
            }
        }
        Ok(())
    }
}
