//! Identifiers.

use std::{borrow::Cow, fmt};

use serde::{Deserialize, Serialize};

/// Stable identifier of an exchange or broker, such as `binance-usdm`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VenueId(Cow<'static, str>);

impl VenueId {
    /// Creates a venue identifier. Adapters declare theirs as a constant.
    pub const fn new(id: &'static str) -> Self {
        Self(Cow::Borrowed(id))
    }

    /// Returns the identifier text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for VenueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A tradable product, named by its venue and that venue's own code.
///
/// Codes are never translated between venues: `BTCUSDT` and `005930` mean
/// something only together with their [`VenueId`].
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct InstrumentId {
    /// Venue that lists the product.
    pub venue: VenueId,
    /// The venue's native product code.
    pub code: String,
}

impl InstrumentId {
    /// Creates an instrument identifier.
    pub fn new(venue: VenueId, code: impl Into<String>) -> Self {
        Self {
            venue,
            code: code.into(),
        }
    }
}

impl fmt::Display for InstrumentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.venue, self.code)
    }
}

macro_rules! string_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Wraps an identifier.
            pub fn new(id: impl Into<String>) -> Self {
                Self(id.into())
            }

            /// Returns the identifier text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_id!(
    /// Order number assigned by the venue.
    OrderId
);
string_id!(
    /// Order identifier chosen by the client, where the venue supports one.
    ClientOrderId
);
