//! Trading hours.

use std::sync::Arc;
use std::time::Duration;

use cex_core::{Error, InstrumentId, SessionState, TradingSessions};
use cex_krx::token::Issuer;
use cex_krx::wire::decode;
use cex_krx::{Date, OpenDays, session_state};
use cex_runtime::{Priority, Query};
use serde::Deserialize;
use tokio::time::Instant;

use crate::client::{Call, Environment, Kis};

const HOLIDAYS: Call = Call {
    path: "/uapi/domestic-stock/v1/quotations/chk-holiday",
    live: "CTCA0903R",
    paper: None,
};
/// Pause after a failed query.
const RETRY_INTERVAL: Duration = Duration::from_secs(60);

/// Last answer about holidays. The venue asks for one query per day.
pub(crate) struct Calendar {
    fetched: Date,
    at: Instant,
    /// `None` after a failure.
    days: Option<Arc<OpenDays>>,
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
    async fn open_days(&self) -> Option<Arc<OpenDays>> {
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

    async fn fetch_open_days(&self, from: Date) -> Result<OpenDays, Error> {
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
        let state = session_state(self.now(), days.as_deref());
        if state == SessionState::Open && self.quote(code).await?.halted() {
            return Ok(SessionState::Halted);
        }
        Ok(state)
    }
}
