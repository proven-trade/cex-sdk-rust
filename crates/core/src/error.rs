//! Errors.

use std::time::Duration;

use crate::{Price, Qty};

/// A request that breaks a rule the SDK can check before sending.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ValidationError {
    /// Limit prices must be above zero.
    #[error("price must be positive")]
    NonPositivePrice,
    /// Quantities must be above zero.
    #[error("quantity must be positive")]
    NonPositiveQty,
    /// The price is not a multiple of the tick size.
    #[error("price {price} is not a multiple of {tick}")]
    PriceIncrement {
        /// Rejected price.
        price: Price,
        /// Tick size at that price.
        tick: Price,
    },
    /// The quantity is not a multiple of the lot size.
    #[error("quantity {qty} is not a multiple of {step}")]
    QtyIncrement {
        /// Rejected quantity.
        qty: Qty,
        /// Lot size.
        step: Qty,
    },
    /// The quantity is below the venue minimum.
    #[error("quantity {qty} is below the minimum {min}")]
    MinQty {
        /// Rejected quantity.
        qty: Qty,
        /// Venue minimum.
        min: Qty,
    },
    /// Price times quantity is below the venue minimum.
    #[error("order value is below the minimum {min}")]
    MinNotional {
        /// Venue minimum.
        min: crate::Money,
    },
    /// The price is outside the daily price limits.
    #[error("price {price} is outside the daily limits {lower}..={upper}")]
    PriceLimit {
        /// Rejected price.
        price: Price,
        /// Lowest allowed price.
        lower: Price,
        /// Highest allowed price.
        upper: Price,
    },
    /// The instrument rules have expired and must be fetched again.
    #[error("instrument rules have expired")]
    StaleRules,
    /// Trading in the instrument is halted.
    #[error("trading is halted")]
    Halted,
    /// A venue-specific rule was broken.
    #[error("{0}")]
    Other(String),
}

/// Venue-neutral classification of a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Credentials were rejected.
    Authentication,
    /// Credentials are valid but not allowed to do this.
    Permission,
    /// The request breaks a rule known before sending.
    Validation,
    /// The venue does not support this option.
    Unsupported,
    /// Not enough balance, buying power or holdings.
    InsufficientBalance,
    /// The order or resource does not exist.
    NotFound,
    /// A rate limit was reached.
    RateLimited,
    /// The market is closed for this request.
    MarketClosed,
    /// The connection failed.
    Network,
    /// The time limit passed.
    Timeout,
    /// The venue is unavailable.
    Unavailable,
    /// The response could not be understood.
    Decode,
    /// The venue rejected the request for another reason.
    Venue,
}

/// A failed operation.
///
/// Messages must never contain credentials, signatures, signed URLs or
/// account numbers.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{kind:?}: {message}")]
pub struct Error {
    /// Venue-neutral classification.
    pub kind: ErrorKind,
    /// Human-readable description, free of secrets.
    pub message: String,
    /// The venue's own error code.
    pub venue_code: Option<String>,
    /// How long the venue asked callers to wait.
    pub retry_after: Option<Duration>,
    /// The broken rule, for [`ErrorKind::Validation`].
    #[source]
    pub validation: Option<Box<ValidationError>>,
}

impl Error {
    /// Creates an error without venue details.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            venue_code: None,
            retry_after: None,
            validation: None,
        }
    }

    /// Creates an [`ErrorKind::Unsupported`] error.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unsupported, message)
    }

    /// Attaches the venue's own error code.
    #[must_use]
    pub fn with_venue_code(mut self, code: impl Into<String>) -> Self {
        self.venue_code = Some(code.into());
        self
    }
}

impl From<ValidationError> for Error {
    fn from(error: ValidationError) -> Self {
        Self {
            validation: Some(Box::new(error.clone())),
            ..Self::new(ErrorKind::Validation, error.to_string())
        }
    }
}
