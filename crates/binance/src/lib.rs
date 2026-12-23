//! Binance USDⓈ-M perpetual futures.
//!
//! [`Usdm`] implements the capability traits of `cex-core`.

mod client;
mod error;
mod market;

pub use client::{Config, Credentials, Endpoints, Environment, Usdm};
