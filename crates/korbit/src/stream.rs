use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://ws-api.digitalx.miraeasset.com/v2/public";
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut args = vec![];
        for (i, &c) in channels.iter().enumerate() {
            let name = topic(c, "orderbook", "trade")?;
            args.push(json!({"requestId":i+1,"method":"subscribe","type":name,"symbols":symbols}));
        }
        Ok(vec![Value::Array(args)])
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["status"] == "fail" {
            return Err(refused());
        }
        if v["status"] == "success" {
            return feed.confirm_channel(num(&v["requestId"])?);
        }
        let id = feed.id(text(&v["symbol"])?)?;
        let d = &v["data"];
        match text(&v["type"])? {
            "orderbook" => feed.book(book(
                &id,
                &d["bids"],
                &d["asks"],
                Some(ms(&d["timestamp"])?),
                Some(("price", "qty")),
            )?),
            "trade" => {
                for a in rows(d)? {
                    feed.trade(trade(
                        &id,
                        &a["tradeId"],
                        &a["price"],
                        &a["qty"],
                        ms(&a["timestamp"])?,
                        buyer_taker(&a["isBuyerTaker"]),
                    )?)?;
                }
                Ok(())
            }
            _ => Err(invalid()),
        }
    }
}
