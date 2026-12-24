use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://ws.kraken.com/v2";
    async fn symbols(t: &Transport, ids: &[InstrumentId]) -> Result<Vec<String>, Error> {
        let pairs = Self::catalog(t).await?;
        let v2 = |asset: &str| match asset {
            "XBT" => "BTC".to_owned(),
            "XDG" => "DOGE".to_owned(),
            other => other.to_owned(),
        };
        ids.iter()
            .map(|id| {
                let p = pairs.iter().find(|p| &p.id == id).ok_or_else(refused)?;
                Ok(format!("{}/{}", v2(&p.base), v2(&p.quote)))
            })
            .collect()
    }
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut frames = vec![];
        for &c in channels {
            let channel = topic(c, "ticker", "trade")?;
            let mut params = json!({"channel":channel,"symbol":symbols,"snapshot":true});
            if c == MarketChannel::Book {
                params["event_trigger"] = json!("bbo");
            }
            frames.push(json!({"method":"subscribe","params":params,"req_id":frames.len()+1}));
        }
        Ok(frames)
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["success"] == false {
            return Err(refused());
        }
        if v["method"] == "subscribe" {
            let r = &v["result"];
            let id = feed.id(text(&r["symbol"])?)?;
            return feed.confirm(
                &id,
                match text(&r["channel"])? {
                    "ticker" => MarketChannel::Book,
                    "trade" => MarketChannel::Trades,
                    _ => return Err(invalid()),
                },
            );
        }
        let ch = text(&v["channel"])?;
        if matches!(ch, "heartbeat" | "status") {
            return Ok(());
        }
        for a in rows(&v["data"])? {
            let id = feed.id(text(&a["symbol"])?)?;
            let time = iso(&a["timestamp"])?;
            match ch {
                "ticker" => feed.book(cex_spot::stream::best(
                    id,
                    &a["bid"],
                    &a["bid_qty"],
                    &a["ask"],
                    &a["ask_qty"],
                    time,
                )?)?,
                "trade" => feed.trade(trade(
                    &id,
                    &a["trade_id"],
                    &a["price"],
                    &a["qty"],
                    time,
                    side(&a["side"]),
                )?)?,
                _ => return Err(invalid()),
            }
        }
        Ok(())
    }
}
