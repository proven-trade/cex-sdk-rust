//! Korean dates and times. Korea has no daylight saving time.

use std::fmt;
use std::ops::Range;

use cex_core::Timestamp;
use cex_runtime::{Clock, Response};
use tokio::time::Instant;

const DAY: i64 = 24 * HOUR;
const HOUR: i64 = 60 * 60 * 1000;
const OFFSET: i64 = 9 * HOUR;
/// Difference to the clock of a venue that is worth correcting. Its responses
/// show whole seconds and take a moment to arrive.
const CLOCK_ERROR: i64 = 2_000;

/// Calendar day in Korea.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Date(i64);

impl Date {
    /// Returns the day of a time.
    pub fn of(time: Timestamp) -> Self {
        Self(time.0.saturating_add(OFFSET).div_euclid(DAY))
    }

    /// Reads `YYYYMMDD`.
    pub fn parse(text: &str) -> Option<Self> {
        if text.len() != 8 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let part = |range: Range<usize>| text.get(range)?.parse::<i64>().ok();
        let (year, month, day) = (part(0..4)?, part(4..6)?, part(6..8)?);
        // Days from a civil date, counting years from March.
        let shifted = if month <= 2 { year - 1 } else { year };
        let month_index = (month + 9) % 12;
        let day_of_year = (153 * month_index + 2) / 5 + day - 1;
        let days = 365 * shifted + shifted / 4 - shifted / 100 + shifted / 400 + day_of_year;
        let date = Self(days - 719_468);
        // Refuses dates such as February 30.
        (date.to_string() == text).then_some(date)
    }

    /// Adds days.
    #[must_use]
    pub fn plus(self, days: i64) -> Self {
        Self(self.0 + days)
    }

    /// Returns the Monday of the same week.
    #[must_use]
    pub fn monday(self) -> Self {
        Self(self.0 - (self.0 + 3).rem_euclid(7))
    }

    /// Whether it is a Saturday or Sunday.
    pub fn is_weekend(self) -> bool {
        self.0 - self.monday().0 >= 5
    }

    /// Returns the time so many minutes after midnight.
    pub fn at(self, minutes: i64) -> Timestamp {
        Timestamp(self.0 * DAY - OFFSET + minutes * 60_000)
    }

    /// Adds a time of day in the form `HHMMSS`.
    pub fn time(self, text: &str) -> Option<Timestamp> {
        if text.len() != 6 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let part = |range: Range<usize>| text.get(range)?.parse::<i64>().ok();
        let (hours, minutes, seconds) = (part(0..2)?, part(2..4)?, part(4..6)?);
        let valid = hours < 24 && minutes < 60 && seconds < 60;
        valid.then(|| Timestamp(self.at(hours * 60 + minutes).0 + seconds * 1000))
    }
}

/// Formats as `YYYYMMDD`.
impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let days = self.0 + 719_468;
        let era = days.div_euclid(146_097);
        let day_of_era = days.rem_euclid(146_097);
        let year_of_era =
            (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let month_index = (5 * day_of_year + 2) / 153;
        let day = day_of_year - (153 * month_index + 2) / 5 + 1;
        let month = (month_index + 2) % 12 + 1;
        let year = year_of_era + era * 400 + i64::from(month <= 2);
        write!(f, "{year:04}{month:02}{day:02}")
    }
}

/// Reads the `Date` header of a response, `Wed, 21 Oct 2026 07:28:00 GMT`.
pub fn http_date(text: &str) -> Option<Timestamp> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let mut parts = text.split(' ').skip(1);
    let (day, month, year) = (parts.next()?, parts.next()?, parts.next()?);
    let month = MONTHS.iter().position(|name| *name == month)? + 1;
    let date = Date::parse(&format!("{year}{month:02}{day}"))?;
    let time = date.time(&parts.next()?.replace(':', ""))?;
    (parts.next() == Some("GMT")).then(|| Timestamp(time.0 + OFFSET))
}

/// Corrects a clock when it differs from the one of the venue that sent a
/// response. Finding an order again depends on its time.
pub fn correct_clock(clock: &Clock, response: &Response) {
    let time = response.header("date").and_then(http_date);
    if let Some(time) = time.filter(|time| (time.0 - clock.now().0).abs() > CLOCK_ERROR) {
        tracing::warn!("the local clock differs from the venue's, following the latter");
        clock.sync(time, Instant::now());
    }
}

/// Returns the time of day as `HHMMSS`.
pub fn time_of_day(time: Timestamp) -> String {
    let seconds = (time.0.saturating_add(OFFSET)).rem_euclid(DAY) / 1000;
    format!(
        "{:02}{:02}{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_dates_both_ways() {
        for (text, midnight) in [
            ("19700101", -32_400_000),
            ("20000229", 951_750_000_000),
            ("20231114", 1_699_887_600_000),
            ("20241231", 1_735_570_800_000),
        ] {
            let date = Date::parse(text).unwrap();
            assert_eq!(date.at(0), Timestamp(midnight), "{text}");
            assert_eq!(date.to_string(), text);
            assert_eq!(Date::of(Timestamp(midnight)), date);
            assert_eq!(Date::of(Timestamp(midnight - 1)), date.plus(-1));
        }
        for bad in [
            "", "2023111", "20230230", "20231301", "2023111a", "+2023111",
        ] {
            assert_eq!(Date::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn converts_times() {
        let date = Date::parse("20231114").unwrap();
        let time = date.time("152959").unwrap();
        assert_eq!(time, Timestamp(1_699_943_399_000));
        assert_eq!(time_of_day(time), "152959");
        for bad in ["", "240000", "096000", "15295", "15:295"] {
            assert_eq!(date.time(bad), None, "{bad}");
        }
    }

    #[test]
    fn reads_http_dates() {
        let time = http_date("Tue, 14 Nov 2023 22:13:20 GMT");
        assert_eq!(time, Some(Timestamp(1_700_000_000_000)));
        for bad in [
            "",
            "Tue, 14 Nov 2023 22:13:20",
            "Tue, 14 Foo 2023 22:13:20 GMT",
        ] {
            assert_eq!(http_date(bad), None, "{bad}");
        }
    }

    #[test]
    fn knows_weekends() {
        let monday = Date::parse("20231113").unwrap();
        let weekend: Vec<_> = (0..7).map(|days| monday.plus(days).is_weekend()).collect();
        assert_eq!(weekend, [false, false, false, false, false, true, true]);
        assert!((0..7).all(|days| monday.plus(days).monday() == monday));
    }
}
