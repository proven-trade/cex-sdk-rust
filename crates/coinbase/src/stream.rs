use super::*;
use cex_spot::stream::{Feed, Streaming, refused, topic};
use serde_json::json;

impl Streaming for Api {
    const WS: &'static str = "wss://advanced-trade-ws.coinbase.com";
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        _: Timestamp,
    ) -> Result<Vec<Value>, Error> {
        let mut frames = vec![json!({"type":"subscribe","channel":"heartbeats"})];
        for &c in channels {
            let channel = topic(c, "ticker", "market_trades")?;
            frames.push(json!({"type":"subscribe","product_ids":symbols,"channel":channel}));
        }
        Ok(frames)
    }
    fn message(feed: &mut Feed, v: &Value) -> Result<(), Error> {
        if v["type"] == "error" {
            return Err(refused());
        }
        let channel = text(&v["channel"])?;
        if channel == "heartbeats" {
            return Ok(());
        }
        for event in rows(&v["events"])? {
            match channel {
                "subscriptions" => {
                    for (name, c) in [
                        ("ticker", MarketChannel::Book),
                        ("market_trades", MarketChannel::Trades),
                    ] {
                        if let Some(ids) = event["subscriptions"][name].as_array() {
                            for s in ids {
                                feed.confirm(&feed.id(text(s)?)?, c)?;
                            }
                        }
                    }
                }
                "ticker" => {
                    for a in rows(&event["tickers"])? {
                        let id = feed.id(text(&a["product_id"])?)?;
                        feed.book(cex_spot::stream::best(
                            id,
                            &a["best_bid"],
                            &a["best_bid_quantity"],
                            &a["best_ask"],
                            &a["best_ask_quantity"],
                            iso(&v["timestamp"])?,
                        )?)?;
                    }
                }
                "market_trades" => {
                    for a in rows(&event["trades"])? {
                        let id = feed.id(text(&a["product_id"])?)?;
                        // The Advanced Trade channel describes the maker.
                        let taker = side(&a["side"]).map(|s| {
                            if s == Side::Buy {
                                Side::Sell
                            } else {
                                Side::Buy
                            }
                        });
                        feed.trade(trade(
                            &id,
                            &a["trade_id"],
                            &a["price"],
                            &a["size"],
                            iso(&a["time"])?,
                            taker,
                        )?)?;
                    }
                }
                _ => return Err(invalid()),
            }
        }
        Ok(())
    }
}
