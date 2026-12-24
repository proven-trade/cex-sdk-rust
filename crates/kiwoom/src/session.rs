//! Trading hours.

use std::sync::PoisonError;

use cex_core::{Error, InstrumentId, SessionState, TradingSessions};
use cex_krx::token::Issuer;
use cex_krx::{Date, session_state};

use crate::client::Kiwoom;

/// Samsung Electronics, which trades every minute.
const PROBE: &str = "005930";
/// Begin of the regular session in minutes after midnight.
const OPENING: i64 = 9 * 60;

impl Kiwoom {
    /// Whether the regular session of this day has seen a trade.
    async fn has_traded(&self, today: Date) -> Result<bool, Error> {
        let seen = || {
            let traded = self.inner.traded.lock();
            traded.unwrap_or_else(PoisonError::into_inner)
        };
        if *seen() == Some(today) {
            return Ok(true);
        }
        let last = self.last_minute(PROBE).await?;
        let traded = last.is_some_and(|time| time >= today.at(OPENING));
        if traded {
            *seen() = Some(today);
        }
        Ok(traded)
    }
}

impl TradingSessions for Kiwoom {
    /// Reports the regular session of the KRX, 09:00 to 15:30, by the clock of
    /// this computer. The after-market and Nextrade are not included.
    ///
    /// Kiwoom does not say which days are holidays. During trading hours the
    /// session is `Unknown` until Samsung Electronics has traded, which on a
    /// holiday means all day.
    async fn session(&self, id: &InstrumentId) -> Result<SessionState, Error> {
        let code = self.code(id)?;
        let now = self.now();
        let state = session_state(now, None);
        if state != SessionState::Unknown || !self.has_traded(Date::of(now)).await? {
            return Ok(state);
        }
        Ok(match self.listing(code).await?.halted() {
            true => SessionState::Halted,
            false => SessionState::Open,
        })
    }
}
