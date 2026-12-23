//! Binance USDⓈ-M perpetual futures.
//!
//! [`Usdm`] implements the capability traits of `cex-core`.

mod account;
mod algo;
mod client;
mod error;
mod market;
mod private;
mod sign;
mod stream;
mod trade;
mod user;

pub use algo::{
    AlgoAmount, AlgoId, AlgoKind, AlgoOrder, AlgoOutcome, AlgoRef, AlgoRequest, AlgoStatus,
    MarkPrice, Native, WorkingPrice,
};
pub use client::{Config, Credentials, Endpoints, Environment, Usdm};
pub use trade::{PositionSide, UsdmOptions};
