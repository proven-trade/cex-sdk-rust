use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://api.huobi.pro/ws";
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut frames = vec![];
        for s in symbols {
            for &c in channels {
                let name = topic(c, "depth.step0", "trade.detail")?;
                frames.push(
                    json!({"id":(frames.len()+1).to_string(),"sub":format!("market.{s}.{name}")}),
                );
            }
        }
        Ok(frames)
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if let Some(ping) = v.get("ping") {
            feed.reply(json!({"pong":ping}));
            return Ok(());
        }
        if v["status"] == "error" {
            return Err(refused());
        }
        if v["status"] == "ok" {
            return feed.confirm_request(num(&v["id"])?);
        }
        let (symbol, ch) = text(&v["ch"])?
            .strip_prefix("market.")
            .and_then(|s| s.split_once('.'))
            .ok_or_else(invalid)?;
        let id = feed.id(symbol)?;
        let tick = &v["tick"];
        match ch {
            "depth.step0" => feed.book(book(
                &id,
                &tick["bids"],
                &tick["asks"],
                Some(ms(&v["ts"])?),
                None,
            )?),
            "trade.detail" => {
                for a in rows(&tick["data"])? {
                    feed.trade(trade(
                        &id,
                        &a["tradeId"],
                        &a["price"],
                        &a["amount"],
                        ms(&a["ts"])?,
                        side(&a["direction"]),
                    )?)?;
                }
                Ok(())
            }
            _ => Err(invalid()),
        }
    }
    fn binary(feed: &mut Feed, bytes: &[u8]) -> Result<(), Error> {
        use std::io::Read;
        const MAX: u64 = 4 * 1024 * 1024;
        let mut buf = Vec::new();
        flate2::read::GzDecoder::new(bytes)
            .take(MAX + 1)
            .read_to_end(&mut buf)
            .map_err(|_| invalid())?;
        if buf.len() as u64 > MAX {
            return Err(invalid());
        }
        Self::message(feed, &serde_json::from_slice(&buf).map_err(|_| invalid())?)
    }
}
