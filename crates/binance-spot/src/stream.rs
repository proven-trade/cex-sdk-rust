use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://stream.binance.com:443/stream";
    async fn symbols(_t: &Transport, ids: &[InstrumentId]) -> Result<Vec<String>, Error> {
        Ok(ids.iter().map(|id| id.code.to_ascii_lowercase()).collect())
    }
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut params = Vec::new();
        for s in symbols {
            for &c in channels {
                let name = topic(c, "depth5@100ms", "trade")?;
                params.push(format!("{s}@{name}"));
            }
        }
        Ok(vec![json!({"method":"SUBSCRIBE","params":params,"id":1})])
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v.get("code").is_some() {
            return Err(refused());
        }
        if v["id"] == 1 && v.get("result") == Some(&Value::Null) {
            feed.confirm_all();
            return Ok(());
        }
        let (code, channel) = text(&v["stream"])?.split_once('@').ok_or_else(invalid)?;
        let id = feed.id(code)?;
        let a = &v["data"];
        match channel {
            "depth5@100ms" => feed.book(book(&id, &a["bids"], &a["asks"], None, None)?),
            "trade" => {
                matches_symbol(&a["s"], &id)?;
                let taker = a["m"]
                    .as_bool()
                    .map(|maker| if maker { Side::Sell } else { Side::Buy });
                feed.trade(trade(&id, &a["t"], &a["p"], &a["q"], ms(&a["T"])?, taker)?)
            }
            _ => Err(invalid()),
        }
    }
}
