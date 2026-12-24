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
#[cfg(feature = "kis")]
pub use cex_kis as kis;
#[cfg(feature = "kiwoom")]
pub use cex_kiwoom as kiwoom;
