//! Orders.

/// Where an order is executed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Exchange {
    /// Korea Exchange.
    #[default]
    Krx,
    /// Nextrade, the alternative exchange.
    Nxt,
    /// The broker chooses between both.
    Sor,
}

/// Order options only KIS understands.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KisOptions {
    /// Where to execute the order. Paper trading supports only the KRX.
    pub exchange: Exchange,
}
