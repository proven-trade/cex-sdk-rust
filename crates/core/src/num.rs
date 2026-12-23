//! Exact decimal quantities.

use std::{fmt, str::FromStr};

use rust_decimal::{Decimal, RoundingStrategy, prelude::ToPrimitive};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

/// Text that is not a decimal number the SDK can hold exactly.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid decimal number")]
pub struct ParseNumberError;

fn parse_exact(text: &str) -> Result<Decimal, ParseNumberError> {
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else {
        return Decimal::from_str_exact(text).map_err(|_| ParseNumberError);
    };
    // `Decimal::from_scientific` rounds long mantissas, so scale by hand.
    let mantissa = Decimal::from_str_exact(mantissa).map_err(|_| ParseNumberError)?;
    let exponent: i32 = exponent.parse().map_err(|_| ParseNumberError)?;
    shift(mantissa.normalize(), exponent).ok_or(ParseNumberError)
}

/// Multiplies by a power of ten, or returns `None` if that is not exact.
fn shift(value: Decimal, exponent: i32) -> Option<Decimal> {
    if value.is_zero() {
        return Some(Decimal::ZERO);
    }
    let mut mantissa = value.mantissa();
    let mut scale = i32::try_from(value.scale()).ok()?.checked_sub(exponent)?;
    // `10e-29` fits only as `1e-28`.
    while scale > Decimal::MAX_SCALE as i32 && mantissa % 10 == 0 {
        mantissa /= 10;
        scale -= 1;
    }
    if let Ok(scale) = u32::try_from(scale) {
        return Decimal::try_from_i128_with_scale(mantissa, scale).ok();
    }
    let factor = 10_i128.checked_pow(scale.unsigned_abs())?;
    Decimal::try_from_i128_with_scale(mantissa.checked_mul(factor)?, 0).ok()
}

macro_rules! number {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(Decimal);

        impl $name {
            /// Zero.
            pub const ZERO: Self = Self(Decimal::ZERO);

            /// Wraps an exact decimal.
            pub const fn new(value: Decimal) -> Self {
                Self(value)
            }

            /// Returns the exact decimal.
            pub const fn get(self) -> Decimal {
                self.0
            }

            /// Converts to `f64`, losing precision. For analysis, not for orders.
            pub fn to_f64_lossy(self) -> f64 {
                self.0.to_f64().unwrap_or(f64::NAN)
            }
        }

        impl FromStr for $name {
            type Err = ParseNumberError;

            fn from_str(text: &str) -> Result<Self, Self::Err> {
                parse_exact(text).map(Self)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = std::borrow::Cow::<'de, str>::deserialize(deserializer)?;
                text.parse().map_err(D::Error::custom)
            }
        }
    };
}

number!(
    /// Price of one unit.
    Price
);
number!(
    /// Quantity of an instrument.
    Qty
);
number!(
    /// Amount of a currency or settlement asset.
    Money
);

/// Direction used when a caller asks for a value to be rounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Rounding {
    /// Toward negative infinity.
    Floor,
    /// Toward positive infinity.
    Ceil,
    /// To the nearest step, midpoints away from zero.
    Nearest,
}

/// Reports whether `value` is an exact multiple of `step`.
///
/// Returns `false` when `step` is not positive.
pub fn is_multiple(value: Decimal, step: Decimal) -> bool {
    step > Decimal::ZERO && value.checked_rem(step).is_some_and(|rest| rest.is_zero())
}

/// Rounds `value` to a multiple of `step`.
///
/// Returns `None` when `step` is not positive or the result does not fit.
pub fn quantize(value: Decimal, step: Decimal, rounding: Rounding) -> Option<Decimal> {
    if step <= Decimal::ZERO {
        return None;
    }
    let rest = value.checked_rem(step)?;
    if rest.is_zero() {
        return Some(value);
    }
    // Work from the exact remainder: value / step may not be representable.
    let toward_zero = value.checked_sub(rest)?;
    let steps = match rounding {
        Rounding::Floor => (rest / step).floor(),
        Rounding::Ceil => (rest / step).ceil(),
        Rounding::Nearest => {
            (rest / step).round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero)
        }
    };
    toward_zero.checked_add(steps.checked_mul(step)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn parses_exactly_including_exponents() {
        assert_eq!(
            "1e-8".parse::<Price>().unwrap(),
            "0.00000001".parse().unwrap()
        );
        assert_eq!("0.10".parse::<Price>().unwrap().to_string(), "0.10");
        assert!("abc".parse::<Price>().is_err());
        assert!("".parse::<Qty>().is_err());
        // More digits than a Decimal can hold must fail, not round.
        assert!(
            "0.12345678901234567890123456789012"
                .parse::<Price>()
                .is_err()
        );
    }

    #[test]
    fn exponents_never_round() {
        for text in [
            "0.12345678901234567890123456789012e0",
            "1.00000000000000000000000000004e0",
            "1e-29",
            "1e29",
            "1e",
            "e5",
            "1e999999999999",
        ] {
            assert!(text.parse::<Price>().is_err(), "{text}");
        }
        for (text, plain) in [
            ("1.5E+3", "1500"),
            ("-2.50e-1", "-0.25"),
            ("0e-40", "0"),
            ("10e-29", "0.0000000000000000000000000001"),
        ] {
            assert_eq!(text.parse::<Price>(), plain.parse(), "{text}");
        }
    }

    #[test]
    fn serde_uses_strings() {
        let price: Price = serde_json::from_str("\"1000.10\"").unwrap();
        assert_eq!(serde_json::to_string(&price).unwrap(), "\"1000.10\"");
    }

    #[test]
    fn multiples_are_exact() {
        assert!(is_multiple(dec!(1000.10), dec!(0.10)));
        assert!(!is_multiple(dec!(1000.11), dec!(0.10)));
        assert!(!is_multiple(dec!(1), dec!(0)));
    }

    #[test]
    fn quantize_rounds_only_as_asked() {
        assert_eq!(
            quantize(dec!(10.7), dec!(0.5), Rounding::Floor),
            Some(dec!(10.5))
        );
        assert_eq!(
            quantize(dec!(10.6), dec!(0.5), Rounding::Ceil),
            Some(dec!(11.0))
        );
        assert_eq!(
            quantize(dec!(10.75), dec!(0.5), Rounding::Nearest),
            Some(dec!(11.0))
        );
        assert_eq!(
            quantize(dec!(10.5), dec!(0.5), Rounding::Ceil),
            Some(dec!(10.5))
        );
        assert_eq!(quantize(dec!(1), dec!(0), Rounding::Floor), None);
    }
}
