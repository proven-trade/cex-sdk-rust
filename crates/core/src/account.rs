//! Account state.

use rust_decimal::Decimal;

use crate::{InstrumentId, Money, Price, Qty};

/// Cash or collateral in one asset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Balance {
    /// Asset code, such as `USDT` or `KRW`.
    pub asset: String,
    /// Total amount.
    pub total: Money,
    /// Amount available for new orders.
    pub available: Money,
}

/// Futures position or stock holding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Position {
    /// Instrument.
    pub instrument: InstrumentId,
    /// Signed quantity. Negative means short; stock holdings are never negative.
    pub net: Decimal,
    /// Quantity that can be closed or sold now, if the venue reports it.
    pub closable: Option<Qty>,
    /// Average entry price.
    pub entry_price: Option<Price>,
    /// Unrealized profit in the settlement currency.
    pub unrealized: Option<Money>,
}
