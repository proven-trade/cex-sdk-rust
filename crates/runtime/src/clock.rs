//! Venue time.

use std::sync::{PoisonError, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cex_core::Timestamp;
use tokio::time::Instant;

/// Estimates the venue's clock.
///
/// After synchronization it follows the monotonic clock, so corrections of the
/// local wall clock do not affect request signatures.
#[derive(Debug, Default)]
pub struct Clock {
    synced: RwLock<Option<(Instant, i64)>>,
}

impl Clock {
    /// Creates a clock that shows local time until it is synchronized.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the estimated venue time.
    pub fn now(&self) -> Timestamp {
        let synced = *self.synced.read().unwrap_or_else(PoisonError::into_inner);
        Timestamp(match synced {
            Some((at, server)) => server.saturating_add(millis(at.elapsed())),
            None => local_millis(),
        })
    }

    /// Learns the venue time from a response that just arrived for a request
    /// sent at `sent`.
    pub fn sync(&self, server: Timestamp, sent: Instant) {
        let now = Instant::now();
        let one_way = millis(now.saturating_duration_since(sent) / 2);
        let synced = Some((now, server.0.saturating_add(one_way)));
        *self.synced.write().unwrap_or_else(PoisonError::into_inner) = synced;
    }
}

fn local_millis() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(since) => millis(since),
        Err(before) => -millis(before.duration()),
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_the_server_time() {
        let clock = Clock::new();
        let local = clock.now().0;
        clock.sync(Timestamp(local + 60_000), Instant::now());
        assert!((clock.now().0 - local - 60_000).abs() < 1_000);
        clock.sync(Timestamp(local - 60_000), Instant::now());
        assert!((clock.now().0 - local + 60_000).abs() < 1_000);
    }

    #[test]
    fn assumes_the_server_answered_halfway() {
        let clock = Clock::new();
        let sent = Instant::now() - Duration::from_secs(20);
        clock.sync(Timestamp(1_000_000_000_000), sent);
        assert!((clock.now().0 - 1_000_000_010_000).abs() < 1_000);
    }

    #[tokio::test(start_paused = true)]
    async fn ignores_local_clock_changes_once_synchronized() {
        let clock = Clock::new();
        clock.sync(Timestamp(1_000), Instant::now());
        // Only the monotonic clock moves here, the wall clock does not.
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(clock.now(), Timestamp(6_000));
    }
}
