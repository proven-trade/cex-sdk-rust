//! Numbers and codes as Kiwoom writes them.

use cex_core::{Error, ErrorKind, Money, Price, Qty};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};

/// A number with leading zeros and perhaps a sign. Blank means zero.
pub(crate) fn number(text: &str) -> Option<Decimal> {
    match text.trim() {
        "" => Some(Decimal::ZERO),
        text => text.parse().ok(),
    }
}

/// A price. Its sign shows whether it has risen or fallen since yesterday.
pub(crate) fn price(text: &str) -> Option<Price> {
    number(text).map(|value| Price::new(value.abs()))
}

/// A quantity. Its sign can show the side of a trade.
pub(crate) fn qty(text: &str) -> Option<Qty> {
    number(text).map(|value| Qty::new(value.abs()))
}

fn read<'de, D: Deserializer<'de>, T>(
    deserializer: D,
    parse: fn(&str) -> Option<T>,
) -> Result<T, D::Error> {
    let text = String::deserialize(deserializer)?;
    // The text can be account data, so the error does not quote it.
    parse(&text).ok_or_else(|| serde::de::Error::custom("not a number"))
}

pub(crate) fn as_number<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
    read(deserializer, number)
}

pub(crate) fn as_money<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Money, D::Error> {
    read(deserializer, |text| number(text).map(Money::new))
}

pub(crate) fn as_price<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Price, D::Error> {
    read(deserializer, price)
}

pub(crate) fn as_qty<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Qty, D::Error> {
    read(deserializer, qty)
}

/// Removes the letter for the kind of product that some functions put before
/// the six characters of a code.
pub(crate) fn plain_code(code: &str) -> &str {
    let code = code.trim();
    match code.strip_prefix(['A', 'J', 'Q']) {
        Some(rest) if rest.len() == 6 => rest,
        _ => code,
    }
}

pub(crate) fn unexpected(what: &str) -> Error {
    let message = format!("the response has an unexpected {what}");
    Error::new(ErrorKind::Decode, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_numbers() {
        for (text, value) in [
            ("-00000000196888", "-196888"),
            ("+0.08", "0.08"),
            ("0000000000", "0"),
            (" ", "0"),
        ] {
            assert_eq!(number(text), Some(value.parse().unwrap()), "{text}");
        }
        assert_eq!(number("12a"), None);
        assert_eq!(price("-00070000").unwrap().to_string(), "70000");
    }

    #[test]
    fn removes_only_prefixes() {
        for (code, plain) in [
            ("A005930", "005930"),
            ("Q500001", "500001"),
            ("005930", "005930"),
            ("0001A0", "0001A0"),
            ("A00593", "A00593"),
        ] {
            assert_eq!(plain_code(code), plain);
        }
    }
}
