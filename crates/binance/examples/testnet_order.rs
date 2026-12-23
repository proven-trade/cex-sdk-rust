//! Places, finds, amends and cancels an order on the Binance futures testnet.
//!
//! ```text
//! BINANCE_TESTNET_KEY=... BINANCE_TESTNET_SECRET=... \
//!     cargo run -p cex-binance --example testnet_order
//! ```

use std::env;
use std::time::Duration;

use cex_binance::{Config, Credentials, Environment, Usdm};
use cex_core::{
    Amendment, Instrument, InstrumentCatalog, Lookup, MarketData, OrderAmend, OrderEntry,
    OrderEvents, OrderRequest, PositionEffect, Price, Qty, Rounding, Side, SubmitOutcome,
};
use futures_util::StreamExt;
use rust_decimal::Decimal;
use tokio::time::timeout;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = env::var("BINANCE_TESTNET_KEY")?;
    let secret = env::var("BINANCE_TESTNET_SECRET")?;
    let mut config = Config::new(Environment::Testnet);
    config.credentials = Some(Credentials::new("example", key, secret));
    let client = Usdm::new(config)?;
    client.sync_time().await?;

    let instrument = client.instrument("BTCUSDT").await?;
    let id = instrument.id.clone();
    let mut events = client.order_events().await?;

    // Far enough below the market to stay open.
    let last = client.ticker(&id).await?.last;
    let below = |percent: i64| {
        let price = Price::new(last.get() * Decimal::new(100 - percent, 2));
        instrument
            .round_price(price, Rounding::Floor)
            .ok_or("no valid price")
    };
    let (price, lower) = (below(3)?, below(4)?);
    let qty = Qty::new(Decimal::from(200) / lower.get());
    let qty = instrument
        .round_qty(qty, Rounding::Ceil)
        .ok_or("no valid quantity")?;

    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);
    let prepared = client.prepare(&instrument, request)?;
    let ticket = prepared.ticket().clone();
    match client.submit(prepared).await {
        SubmitOutcome::Accepted(ack) => println!("accepted: {ack:?}"),
        other => println!("not confirmed: {other:?}"),
    }
    let Lookup::Found { order, .. } = client.lookup(&ticket).await? else {
        return Err("the order does not exist".into());
    };
    println!("found: {order:?}");
    let change = Amendment { price: lower, qty };
    println!(
        "amended: {:?}",
        client.amend(&instrument, &order, change).await
    );
    println!("canceled: {:?}", client.cancel(&order.reference).await);

    // Placed, amended and canceled.
    for _ in 0..3 {
        match timeout(Duration::from_secs(10), events.next()).await {
            Ok(Some(event)) => println!("event: {:?}", event?),
            _ => return Err("order events are missing".into()),
        }
    }
    Ok(())
}
