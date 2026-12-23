//! HTTP, WebSocket and rate limiting shared by venue adapters.
//!
//! Applications normally use a venue adapter instead of this crate. Types of
//! the underlying HTTP and WebSocket libraries are not part of the public API.

//T2 mod clock;
//T2 mod exec;
//T2 mod http;
mod limit;
pub mod ws;

pub use bytes::Bytes;
//T2 pub use clock::Clock;
//T2 pub use exec::Executor;
//T2 pub use http::{Http, HttpConfig, Request, Response, SendFailure};
pub use limit::{Charge, Limiter, Priority, Rule};
