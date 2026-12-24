//! HTTP, WebSocket and rate limiting shared by venue adapters.
//!
//! Applications normally use a venue adapter instead of this crate. Types of
//! the underlying HTTP and WebSocket libraries are not part of the public API.

mod clock;
mod exec;
pub mod feed;
mod http;
mod limit;
mod outcome;
mod query;
pub mod ws;

pub use bytes::Bytes;
pub use clock::Clock;
pub use exec::Executor;
pub use http::{Http, HttpConfig, Request, Response, SendFailure};
pub use limit::{Charge, Limiter, Priority, Rule};
pub use outcome::{Failure, outcome};
pub use query::Query;
