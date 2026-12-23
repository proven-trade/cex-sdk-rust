//! Venue time.

use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cex_core::Timestamp;
use tokio::time::Instant;

/// Local time corrected towards the venue's clock.
#[derive(Debug, Default)]
pub struct Clock {
    offset: AtomicI64,
}

impl Clock {
    /// Creates a clock that shows local time until it is synchronized.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the estimated venue time.
    pub fn now(&self) -> Timestamp {
        Timestamp(local_millis() + self.offset.load(Ordering::Relaxed))
    }

    /// Learns the offset from a server time response that just arrived for a
    /// request sent at `sent`.
    pub fn sync(&self, server: Timestamp, sent: Instant) {
        let one_way = millis(sent.elapsed() / 2);
        let offset = server.0 + one_way - local_millis();
        self.offset.store(offset, Ordering::Relaxed);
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
}
