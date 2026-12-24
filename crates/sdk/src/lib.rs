//! One API for crypto exchanges and Korean securities brokers.
//!
//! Every venue implements the traits for what it can do, such as
//! [`MarketData`], [`OrderEntry`] or [`PerpSettings`]. Code that is generic
//! over these traits works with every venue that has them, and using something
//! a venue lacks does not compile.
//!
//! ```no_run
//! use cex_sdk::{
//!     Instrument, OrderEntry, OrderRequest, PositionEffect, Price, Qty, Side, SubmitOutcome,
//! };
//!
//! async fn buy<V: OrderEntry>(venue: &V, instrument: &V::Instrument, price: Price, qty: Qty) {
//!     let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);
//!     match venue.place(instrument, request).await {
//!         SubmitOutcome::Accepted(ack) => println!("accepted as {}", ack.order.order_id),
//!         SubmitOutcome::Rejected(rejection) => println!("refused: {}", rejection.0),
//!         SubmitOutcome::NotSent(error) => println!("never sent: {error}"),
//!         // It may be live. Nothing is sent twice, so look first.
//!         SubmitOutcome::Unknown(ticket) => println!("{:?}", venue.lookup(&ticket).await),
//!     }
//! }
//! ```
//!
//! Each venue is a feature, and all are enabled by default.

pub use cex_core::*;
/// Settings that all venues share.
pub use cex_runtime::{HttpConfig, Limiter};

#[cfg(feature = "binance")]
pub use cex_binance as binance;
#[cfg(feature = "binance-spot")]
pub use cex_binance_spot as binance_spot;
#[cfg(feature = "bitget")]
pub use cex_bitget as bitget;
#[cfg(feature = "bithumb")]
pub use cex_bithumb as bithumb;
#[cfg(feature = "bybit")]
pub use cex_bybit as bybit;
#[cfg(feature = "coinbase")]
pub use cex_coinbase as coinbase;
#[cfg(feature = "coinone")]
pub use cex_coinone as coinone;
#[cfg(feature = "cryptocom")]
pub use cex_cryptocom as cryptocom;
#[cfg(feature = "dbsec")]
pub use cex_dbsec as dbsec;
#[cfg(feature = "gateio")]
pub use cex_gateio as gateio;
#[cfg(feature = "htx")]
pub use cex_htx as htx;
#[cfg(feature = "kis")]
pub use cex_kis as kis;
#[cfg(feature = "kiwoom")]
pub use cex_kiwoom as kiwoom;
#[cfg(feature = "korbit")]
pub use cex_korbit as korbit;
#[cfg(feature = "kraken")]
pub use cex_kraken as kraken;
#[cfg(feature = "kucoin")]
pub use cex_kucoin as kucoin;
#[cfg(feature = "ls")]
pub use cex_ls as ls;
#[cfg(feature = "mexc")]
pub use cex_mexc as mexc;
#[cfg(feature = "okx")]
pub use cex_okx as okx;
#[cfg(feature = "upbit")]
pub use cex_upbit as upbit;
