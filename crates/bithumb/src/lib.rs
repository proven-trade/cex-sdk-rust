//! Bithumb spot markets.

use cex_core::*;
use cex_spot::won;
use cex_spot::{Client, Exchange, Transport};
pub use cex_spot::{Config, Credentials};
use serde_json::Value;

/// Spot market client with optional account and order access.
pub type Spot = Client<Api>;
/// Exchange-specific REST format.
pub struct Api;
impl won::Krw for Api {
    const API: won::Protocol = won::Protocol::Bithumb;
}
impl Exchange for Api {
    const ID: &'static str = "bithumb-spot";
    const URL: &'static str = "https://api.bithumb.com";
    const RATE: u32 = 4;
    fn success(v: &Value) -> bool {
        v.get("error").is_none()
    }
    async fn catalog(t: &Transport) -> Result<Vec<SpotInstrument>, Error> {
        won::catalog(t, <Self as won::Krw>::API).await
    }
    async fn ticker(t: &Transport, id: &InstrumentId) -> Result<Ticker, Error> {
        won::ticker(t, id).await
    }
    async fn book(t: &Transport, id: &InstrumentId, _depth: usize) -> Result<OrderBook, Error> {
        won::snapshot(t, id).await
    }
    async fn trades(t: &Transport, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        won::trades(t, id, limit).await
    }
    async fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        won::candles(t, id, r, cex_spot::wire::kst).await
    }
}
