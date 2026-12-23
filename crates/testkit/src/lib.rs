//! In-memory venues and the conformance suite every adapter must pass.

pub mod conformance;
mod fake;
pub mod mock;

pub use fake::{EquityProfile, FakeEquity, FakePerp, FakeVenue, Fault, PerpProfile, Profile};
