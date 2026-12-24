//! Places, finds, amends and cancels an order in Kiwoom paper trading
//! (모의투자). Run it while the market is open, from an address that is
//! registered at Kiwoom.
//!
//! ```text
//! KIWOOM_PAPER_APP_KEY=... KIWOOM_PAPER_APP_SECRET=... \
//!     cargo run -p cex-kiwoom --example paper_order
//! ```

use std::env;
use std::time::Duration;

use cex_core::{
    AccountRead, Amendment, InstrumentCatalog, Lookup, MarketData, OrderAmend, OrderEntry,
    OrderEvents, OrderQuery, OrderRequest, PositionEffect, Qty, Side, SubmitOutcome,
    TradingSessions,
};
use cex_kiwoom::{Config, Credentials, Environment, Kiwoom};
use futures_util::StreamExt;
use tokio::time::timeout;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The reason for an unknown outcome appears only in the log.
    tracing_subscriber::fmt().init();
    let credentials = Credentials::new(
        env::var("KIWOOM_PAPER_APP_KEY")?,
        env::var("KIWOOM_PAPER_APP_SECRET")?,
    );
    let mut config = Config::new(Environment::Paper, credentials);
    // One request per second makes the default of ten seconds too short.
    config.timeout = Duration::from_secs(30);
    let client = Kiwoom::new(config)?;

    let instrument = client.instrument("005930").await?;
    let id = instrument.id.clone();
    println!("session: {:?}", client.session(&id).await?);
    println!("balances: {:?}", client.balances().await?);
    let mut events = client.order_events().await?;

    // Low enough to stay open.
    let book = client.order_book(&id, 10).await?;
    let [.., higher, lowest] = book.bids.as_slice() else {
        return Err("the order book is empty".into());
    };

    // More than anybody can pay for. How Kiwoom refuses an order is not
    // documented, so look at the code and the message in the log.
    let too_many: Qty = "100000000".parse()?;
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, lowest.price, too_many);
    match client.place(&instrument, request).await {
        SubmitOutcome::Accepted(ack) => {
            println!("unexpectedly accepted: {ack:?}");
            println!("canceled: {:?}", client.cancel(&ack.order).await);
        }
        other => println!("refusal: {other:?}"),
    }

    let qty: Qty = "1".parse()?;
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, higher.price, qty);
    let prepared = client.prepare(&instrument, request)?;
    let ticket = prepared.ticket().clone();
    match client.submit(prepared).await {
        SubmitOutcome::Accepted(ack) => println!("accepted: {ack:?}"),
        other => println!("not confirmed: {other:?}"),
    }
    let order = match client.lookup(&ticket).await? {
        Lookup::Found { order, .. } => order,
        other => {
            println!("check your open orders by hand: {other:?}");
            return Err("the order was not found or is ambiguous".into());
        }
    };
    println!("found: {order:?}");
    let price = lowest.price;
    let amended = client.amend(&instrument, &order, Amendment { price, qty });
    println!("amended: {:?}", amended.await);
    println!("original: {:?}", client.order(&order.reference).await?);
    let ticket = cex_core::OrderTicket::cancel(&order.reference, ticket.created_at);
    if let Lookup::Found { order, .. } = client.lookup(&ticket).await? {
        println!("canceled: {:?}", client.cancel(&order.reference).await);
        println!("final: {:?}", client.order(&order.reference).await?);
    }
    while let Ok(Some(event)) = timeout(Duration::from_secs(10), events.next()).await {
        println!("event: {:?}", event?);
    }
    Ok(())
}
