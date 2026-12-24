//! What the adapters of Korean securities brokers share: the rules of the
//! market, access tokens, the meaning of an order history and the one real-time
//! connection that a broker allows.
//!
//! Nothing here knows the messages of a certain broker.

mod candles;
pub mod cash;
mod credentials;
pub mod history;
pub mod hub;
pub mod rest;
mod rules;
mod time;
pub mod token;
pub mod wire;

pub use candles::Pages;
pub use credentials::Credentials;
pub use rules::{
    Exchange, OpenDays, check_amendment, check_effect, next_rule_change, session_state, ticks,
};
pub use time::{Date, correct_clock, http_date, time_of_day};
pub use token::{FileStore, MemoryStore, Token, TokenStore};
