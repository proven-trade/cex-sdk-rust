//! Places, finds, amends and cancels an order in KIS paper trading (모의투자).
//! Run it while the market is open.
//!
//! ```text
//! KIS_PAPER_APP_KEY=... KIS_PAPER_APP_SECRET=... KIS_PAPER_ACCOUNT=12345678 KIS_HTS_ID=... \
//!     cargo run -p cex-kis --example paper_order
//! ```

use std::env;
use std::sync::Arc;
use std::time::Duration;

use cex_core::{
    AccountRead, Amendment, InstrumentCatalog, Lookup, MarketData, OrderAmend, OrderEntry,
    OrderEvents, OrderQuery, OrderRequest, PositionEffect, Qty, Side, SubmitOutcome,
    TradingSessions,
};
use cex_kis::{Account, Config, Credentials, Environment, FileStore, Kis};
use futures_util::StreamExt;
use tokio::time::timeout;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let credentials = Credentials::new(
        env::var("KIS_PAPER_APP_KEY")?,
        env::var("KIS_PAPER_APP_SECRET")?,
    );
    let mut config = Config::new(Environment::Paper, credentials);
    config.account = Some(Account::new(env::var("KIS_PAPER_ACCOUNT")?, "01")?);
    config.hts_id = Some(env::var("KIS_HTS_ID")?);
    // The venue sends a message to the user's phone for each new token.
    let home = env::home_dir().ok_or("no home directory")?;
    config.tokens = Arc::new(FileStore::new(home.join(".cex-sdk")));
    // One request per second makes the default of ten seconds too short.
    config.timeout = Duration::from_secs(30);
    let client = Kis::new(config)?;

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
