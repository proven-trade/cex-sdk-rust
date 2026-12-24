//! Rules of the Korean market.

use std::collections::BTreeMap;

use cex_core::{
    Amendment, EquityInstrument, EquityKind, Error, Instrument, Order, OrderKind, PositionEffect,
    Price, Qty, SessionState, Side, TickTable, TimeInForce, Timestamp, ValidationError,
};
use rust_decimal::Decimal;

use crate::time::Date;

/// Regular session in minutes after midnight.
const OPENING: i64 = 9 * 60;
const CLOSING: i64 = 15 * 60 + 30;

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

impl Exchange {
    /// Returns the usual abbreviation.
    pub fn code(self) -> &'static str {
        match self {
            Self::Krx => "KRX",
            Self::Nxt => "NXT",
            Self::Sor => "SOR",
        }
    }

    /// Reads the usual abbreviation.
    pub fn parse(code: &str) -> Option<Self> {
        [Self::Krx, Self::Nxt, Self::Sor]
            .into_iter()
            .find(|exchange| exchange.code() == code)
    }
}

/// Refuses everything but buying stocks and selling holdings. Selling borrowed
/// stock is another function of the brokers.
///
/// # Errors
///
/// Fails when the effect does not fit the side.
pub fn check_effect(side: Side, effect: PositionEffect) -> Result<(), Error> {
    match (side, effect) {
        (Side::Buy, PositionEffect::Open) | (Side::Sell, PositionEffect::Reduce) => Ok(()),
        (Side::Sell, _) => Err(Error::unsupported(
            "only holdings can be sold; use PositionEffect::Reduce",
        )),
        (Side::Buy, _) => Err(Error::unsupported(
            "buying cannot reduce a stock position; use PositionEffect::Open",
        )),
    }
}

/// Checks a change to the price of everything that remains of an order, and
/// returns how much that is. A new quantity would split the order, because the
/// brokers leave the difference at the old price.
///
/// # Errors
///
/// Fails when the order cannot be changed like this.
pub fn check_amendment(
    instrument: &EquityInstrument,
    order: &Order,
    change: Amendment,
    now: Timestamp,
) -> Result<Qty, Error> {
    let invalid = |message: &str| Err(ValidationError::Other(message.into()).into());
    if instrument.id != order.reference.instrument {
        return invalid("the order belongs to another instrument");
    }
    let resting = order.tif == Some(TimeInForce::Day);
    if !matches!(order.kind, Some(OrderKind::Limit(_))) || !resting {
        return Err(Error::unsupported(
            "only limit orders for the day can be amended",
        ));
    }
    if change.qty != order.qty {
        return Err(Error::unsupported(
            "only the price can be changed; cancel the order to change its quantity",
        ));
    }
    if order.filled >= order.qty {
        return invalid("the order is already filled");
    }
    let rest = Qty::new(order.qty.get() - order.filled.get());
    instrument.check(&OrderKind::Limit(change.price), rest, now)?;
    Ok(rest)
}

/// Returns until when price limits that were fetched now are valid.
///
/// They change with the trading day. When the venue switches to the
/// new ones is not documented, but trading starts at 08:00 at the earliest.
pub fn next_rule_change(now: Timestamp) -> Timestamp {
    let today = Date::of(now);
    let opening = today.at(8 * 60);
    if now < opening {
        opening
    } else {
        today.plus(1).at(0)
    }
}

/// Returns the price steps.
///
/// # Panics
///
/// Never, because the tables are well formed.
pub fn ticks(kind: EquityKind) -> TickTable {
    let bands: &[(i64, i64)] = match kind {
        EquityKind::Etf => &[(0, 1), (2_000, 5)],
        _ => &[
            (0, 1),
            (2_000, 5),
            (5_000, 10),
            (20_000, 50),
            (50_000, 100),
            (200_000, 500),
            (500_000, 1_000),
        ],
    };
    let price = |won| Price::new(Decimal::from(won));
    let bands = bands
        .iter()
        .map(|(from, tick)| (price(*from), price(*tick)));
    TickTable::new(bands.collect()).expect("the tables above are well formed")
}

/// Whether the market opens, by day.
pub type OpenDays = BTreeMap<Date, bool>;

/// Returns the state of the regular session, 09:00 to 15:30. A day that is not
/// in `days` is `Unknown` during these hours, unless it is a weekend.
pub fn session_state(now: Timestamp, days: Option<&OpenDays>) -> SessionState {
    let today = Date::of(now);
    let during = now >= today.at(OPENING) && now < today.at(CLOSING);
    let open = if today.is_weekend() {
        Some(false)
    } else {
        days.and_then(|days| days.get(&today).copied())
    };
    match open {
        Some(true) if during => return SessionState::Open,
        None if during => return SessionState::Unknown,
        _ => {}
    }
    let next_open = days.and_then(|days| {
        let mut openings = days
            .iter()
            .filter(|(_, open)| **open)
            .map(|(day, _)| day.at(OPENING));
        openings.find(|opening| *opening > now)
    });
    SessionState::Closed { next_open }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn day(text: &str) -> Date {
        Date::parse(text).unwrap()
    }

    #[test]
    fn follows_the_calendar() {
        // Tuesday, a holiday on Wednesday, and Thursday.
        let days = OpenDays::from([
            (day("20231114"), true),
            (day("20231115"), false),
            (day("20231116"), true),
        ]);
        let closed = |next| SessionState::Closed {
            next_open: Some(day(next).at(OPENING)),
        };
        for (date, minutes, state) in [
            ("20231114", 539, closed("20231114")),
            ("20231114", 540, SessionState::Open),
            ("20231114", 929, SessionState::Open),
            ("20231114", 930, closed("20231116")),
            ("20231115", 600, closed("20231116")),
        ] {
            let now = day(date).at(minutes);
            assert_eq!(session_state(now, Some(&days)), state, "{date} {minutes}");
        }
    }

    #[test]
    fn does_not_guess() {
        let closed = SessionState::Closed { next_open: None };
        let friday = day("20231117");
        for days in [None, Some(&OpenDays::new())] {
            assert_eq!(session_state(friday.at(600), days), SessionState::Unknown);
            assert_eq!(session_state(friday.at(500), days), closed);
            assert_eq!(session_state(friday.plus(1).at(600), days), closed);
        }
    }

    #[test]
    fn limits_end_before_the_next_trading_day() {
        let day = Date::parse("20231114").unwrap();
        for (minutes, until) in [
            (0, day.at(480)),
            (479, day.at(480)),
            (480, day.plus(1).at(0)),
            (1439, day.plus(1).at(0)),
        ] {
            assert_eq!(next_rule_change(day.at(minutes)), until, "{minutes}");
        }
    }
}
