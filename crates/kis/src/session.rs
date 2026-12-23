//! Trading hours.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use cex_core::{Error, InstrumentId, SessionState, Timestamp, TradingSessions};
use cex_runtime::{Priority, Query};
use serde::Deserialize;
use tokio::time::Instant;

use crate::client::{Call, Environment, Kis};
use crate::error::decode;
use crate::time::Date;

const HOLIDAYS: Call = Call {
    path: "/uapi/domestic-stock/v1/quotations/chk-holiday",
    live: "CTCA0903R",
    paper: None,
};
/// Regular session in minutes after midnight.
const OPENING: i64 = 9 * 60;
const CLOSING: i64 = 15 * 60 + 30;
/// Pause after a failed query.
const RETRY_INTERVAL: Duration = Duration::from_secs(60);

/// Whether the market opens, by day.
type Days = BTreeMap<Date, bool>;

/// Last answer about holidays. The venue asks for one query per day.
pub(crate) struct Calendar {
    fetched: Date,
    at: Instant,
    /// `None` after a failure.
    days: Option<Arc<Days>>,
}

#[derive(Deserialize)]
struct Holidays {
    output: Vec<Day>,
}

#[derive(Deserialize)]
struct Day {
    bass_dt: String,
    opnd_yn: String,
}

impl Kis {
    async fn open_days(&self) -> Option<Arc<Days>> {
        if self.inner.config.environment == Environment::Paper {
            return None;
        }
        // Held during the query, so that concurrent calls share it.
        let mut calendar = self.inner.calendar.lock().await;
        let today = Date::of(self.now());
        if let Some(known) = &*calendar {
            let settled = known.days.is_some() || known.at.elapsed() < RETRY_INTERVAL;
            if known.fetched == today && settled {
                return known.days.clone();
            }
        }
        let days = match self.fetch_open_days(today).await {
            Ok(days) => Some(Arc::new(days)),
            Err(error) => {
                tracing::warn!(%error, "could not fetch the trading days");
                None
            }
        };
        *calendar = Some(Calendar {
            fetched: today,
            at: Instant::now(),
            days: days.clone(),
        });
        days
    }

    async fn fetch_open_days(&self, from: Date) -> Result<Days, Error> {
        let query = Query::new()
            .with("BASS_DT", from)
            .with("CTX_AREA_FK", "")
            .with("CTX_AREA_NK", "");
        let page = self.query(HOLIDAYS, Priority::Query, &query, false).await?;
        let days = decode::<Holidays>(&page.body)?.output.into_iter();
        // Leaving out a day that cannot be read makes it unknown, not open.
        let read = |day: Day| {
            let open = match day.opnd_yn.as_str() {
                "Y" => true,
                "N" => false,
                _ => return None,
            };
            Some((Date::parse(&day.bass_dt)?, open))
        };
        Ok(days.filter_map(read).collect())
    }
}

impl TradingSessions for Kis {
    /// Reports the regular session of the KRX, 09:00 to 15:30, by the clock of
    /// this computer. The after-market and Nextrade are not included.
    ///
    /// On the few days when the exchange opens an hour late, such as the first
    /// trading day of the year, the first hour is wrongly reported as open.
    /// Paper trading has no holiday query, so its weekdays are `Unknown` during
    /// trading hours.
    async fn session(&self, id: &InstrumentId) -> Result<SessionState, Error> {
        let code = self.code(id)?;
        let days = self.open_days().await;
        let state = state_at(self.now(), days.as_deref());
        if state == SessionState::Open && self.quote(code).await?.halted() {
            return Ok(SessionState::Halted);
        }
        Ok(state)
    }
}

fn state_at(now: Timestamp, days: Option<&Days>) -> SessionState {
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
        let days = Days::from([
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
            assert_eq!(state_at(now, Some(&days)), state, "{date} {minutes}");
        }
    }

    #[test]
    fn does_not_guess() {
        let closed = SessionState::Closed { next_open: None };
        let friday = day("20231117");
        for days in [None, Some(&Days::new())] {
            assert_eq!(state_at(friday.at(600), days), SessionState::Unknown);
            assert_eq!(state_at(friday.at(500), days), closed);
            assert_eq!(state_at(friday.plus(1).at(600), days), closed);
        }
    }
}
