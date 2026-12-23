//! Rolling-window rate limits.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cex_core::{Error, ErrorKind};
use tokio::time::Instant;

/// Longest accepted block. Binance bans addresses for up to three days.
const MAX_BLOCK: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// One rolling-window limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rule {
    /// Units allowed in any window.
    pub limit: u32,
    /// Window length.
    pub window: Duration,
    /// Units that queries may not use. Orders may use half of them and
    /// cancellations all of them.
    pub reserve: u32,
}

/// Cost of one request against one limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Charge {
    key: &'static str,
    units: u32,
}

impl Charge {
    /// Creates a charge of `units` against the limit named `key`.
    pub const fn new(key: &'static str, units: u32) -> Self {
        Self { key, units }
    }

    /// Returns the name of the limit.
    pub const fn key(&self) -> &'static str {
        self.key
    }
}

/// How far into the reserve a request may go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Priority {
    /// Reads. They leave the whole reserve alone.
    Query,
    /// New and amended orders.
    Order,
    /// Cancellations.
    Cancel,
}

#[derive(Debug)]
struct Bucket {
    rule: Rule,
    used: VecDeque<(Instant, u32)>,
    blocked_until: Option<Instant>,
}

impl Bucket {
    fn expire(&mut self, now: Instant) {
        while let Some((at, _)) = self.used.front() {
            if now.duration_since(*at) < self.rule.window {
                break;
            }
            self.used.pop_front();
        }
    }

    fn total(&self) -> u32 {
        self.used
            .iter()
            .fold(0, |sum, (_, units)| sum.saturating_add(*units))
    }

    fn ceiling(&self, priority: Priority) -> u32 {
        let kept = match priority {
            Priority::Query => self.rule.reserve,
            Priority::Order => self.rule.reserve / 2,
            Priority::Cancel => 0,
        };
        self.rule.limit.saturating_sub(kept)
    }

    /// Earliest time at which `units` fit under `ceiling`.
    fn ready_at(&self, units: u32, ceiling: u32, now: Instant) -> Instant {
        let mut ready = self.blocked_until.map_or(now, |until| until.max(now));
        let mut total = self.total();
        for (at, freed) in &self.used {
            if total.saturating_add(units) <= ceiling {
                break;
            }
            total = total.saturating_sub(*freed);
            ready = ready.max(*at + self.rule.window);
        }
        ready
    }
}

/// Rate limits shared by every client that counts against the same quota.
#[derive(Debug, Default)]
pub struct Limiter {
    buckets: Mutex<HashMap<&'static str, Bucket>>,
}

impl Limiter {
    /// Creates a limiter without limits.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds or replaces a limit. Usage counted so far is kept.
    pub fn set_rule(&self, key: &'static str, rule: Rule) {
        self.lock()
            .entry(key)
            .and_modify(|bucket| bucket.rule = rule)
            .or_insert_with(|| Bucket {
                rule,
                used: VecDeque::new(),
                blocked_until: None,
            });
    }

    /// Raises the counted usage to what the venue reports. Lower reports are
    /// ignored because they may predate requests still on their way.
    pub fn observe(&self, key: &'static str, used: u32) {
        let now = Instant::now();
        if let Some(bucket) = self.lock().get_mut(key) {
            bucket.expire(now);
            let missing = used.saturating_sub(bucket.total());
            if missing > 0 {
                bucket.used.push_back((now, missing));
            }
        }
    }

    /// Stops all requests against a limit for a while. Never shortens an
    /// earlier block, and caps the duration at a week.
    pub fn block(&self, key: &'static str, duration: Duration) {
        let until = Instant::now() + duration.min(MAX_BLOCK);
        if let Some(bucket) = self.lock().get_mut(key) {
            bucket.blocked_until = bucket.blocked_until.max(Some(until));
        }
    }

    /// Waits until every charge fits, then takes all of them at once.
    ///
    /// # Errors
    ///
    /// Fails without taking anything or waiting when the charges cannot fit
    /// before `deadline` ([`ErrorKind::RateLimited`]) or can never fit
    /// ([`ErrorKind::Validation`]).
    pub async fn acquire(
        &self,
        charges: &[Charge],
        priority: Priority,
        deadline: Instant,
    ) -> Result<(), Error> {
        while let Some(ready) = self.try_take(charges, priority)? {
            if ready > deadline {
                let mut error = Error::new(
                    ErrorKind::RateLimited,
                    "the rate limit does not free up before the deadline",
                );
                error.retry_after = Some(ready.duration_since(Instant::now()));
                return Err(error);
            }
            tokio::time::sleep_until(ready).await;
        }
        Ok(())
    }

    /// Takes all charges, or returns when to try again.
    fn try_take(&self, charges: &[Charge], priority: Priority) -> Result<Option<Instant>, Error> {
        let mut needs: HashMap<&'static str, u32> = HashMap::new();
        for charge in charges {
            let units = needs.entry(charge.key).or_default();
            *units = units.saturating_add(charge.units);
        }
        let now = Instant::now();
        let mut buckets = self.lock();
        let mut ready = now;
        for (key, units) in &needs {
            let bucket = buckets.get_mut(key).ok_or_else(|| {
                Error::new(ErrorKind::Validation, format!("unknown rate limit `{key}`"))
            })?;
            bucket.expire(now);
            let ceiling = bucket.ceiling(priority);
            if *units > ceiling {
                return Err(Error::new(
                    ErrorKind::Validation,
                    format!("a request of {units} units can never fit the rate limit `{key}`"),
                ));
            }
            ready = ready.max(bucket.ready_at(*units, ceiling, now));
        }
        if ready > now {
            return Ok(Some(ready));
        }
        for (key, units) in needs {
            if let Some(bucket) = buckets.get_mut(key) {
                bucket.used.push_back((now, units));
            }
        }
        Ok(None)
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<&'static str, Bucket>> {
        self.buckets.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limiter(limit: u32, reserve: u32) -> Limiter {
        let limiter = Limiter::new();
        let window = Duration::from_secs(1);
        limiter.set_rule(
            "a",
            Rule {
                limit,
                window,
                reserve,
            },
        );
        limiter
    }

    fn within(millis: u64) -> Instant {
        Instant::now() + Duration::from_millis(millis)
    }

    async fn take(
        limiter: &Limiter,
        units: u32,
        priority: Priority,
        millis: u64,
    ) -> Result<(), Error> {
        limiter
            .acquire(&[Charge::new("a", units)], priority, within(millis))
            .await
    }

    #[tokio::test(start_paused = true)]
    async fn waits_until_the_window_rolls() {
        let limiter = limiter(2, 0);
        let start = Instant::now();
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
        tokio::time::advance(Duration::from_millis(400)).await;
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
        // Only the first unit has expired after one second.
        take(&limiter, 1, Priority::Query, 5_000).await.unwrap();
        assert_eq!(start.elapsed().as_millis() / 10, 100);
        take(&limiter, 1, Priority::Query, 5_000).await.unwrap();
        assert_eq!(start.elapsed().as_millis() / 10, 140);
    }

    #[tokio::test(start_paused = true)]
    async fn refuses_when_the_deadline_is_too_close() {
        let limiter = limiter(1, 0);
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
        let error = take(&limiter, 1, Priority::Query, 500).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::RateLimited);
        assert!(error.retry_after.unwrap() >= Duration::from_millis(999));
        // The refusal must not consume anything.
        tokio::time::advance(Duration::from_millis(1_001)).await;
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn charges_all_limits_or_none() {
        let limiter = limiter(5, 0);
        let window = Duration::from_secs(10);
        limiter.set_rule(
            "b",
            Rule {
                limit: 1,
                window,
                reserve: 0,
            },
        );
        let both = [Charge::new("a", 1), Charge::new("b", 1)];
        limiter
            .acquire(&both, Priority::Query, within(0))
            .await
            .unwrap();
        limiter
            .acquire(&both, Priority::Query, within(0))
            .await
            .unwrap_err();
        // The failed attempt left the other four units of "a" alone.
        take(&limiter, 4, Priority::Query, 0).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn queries_leave_room_for_orders_and_cancels() {
        let limiter = limiter(10, 4);
        take(&limiter, 6, Priority::Query, 0).await.unwrap();
        take(&limiter, 1, Priority::Query, 0).await.unwrap_err();
        take(&limiter, 2, Priority::Order, 0).await.unwrap();
        take(&limiter, 1, Priority::Order, 0).await.unwrap_err();
        take(&limiter, 2, Priority::Cancel, 0).await.unwrap();
        take(&limiter, 1, Priority::Cancel, 0).await.unwrap_err();
    }

    #[tokio::test(start_paused = true)]
    async fn impossible_requests_fail_at_once() {
        let limiter = limiter(10, 4);
        let error = take(&limiter, 7, Priority::Query, 60_000)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Validation);
        let unknown = [Charge::new("missing", 1)];
        let error = limiter
            .acquire(&unknown, Priority::Query, within(0))
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Validation);
    }

    #[tokio::test(start_paused = true)]
    async fn follows_what_the_venue_reports() {
        let limiter = limiter(10, 0);
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
        limiter.observe("a", 9);
        take(&limiter, 2, Priority::Query, 0).await.unwrap_err();
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
        // A lower report may simply be older than our own requests.
        limiter.observe("a", 1);
        take(&limiter, 1, Priority::Query, 0).await.unwrap_err();
    }

    #[tokio::test(start_paused = true)]
    async fn a_block_applies_to_every_priority() {
        let limiter = limiter(10, 4);
        limiter.block("a", Duration::from_secs(3));
        limiter.block("a", Duration::from_secs(1));
        take(&limiter, 1, Priority::Cancel, 2_900)
            .await
            .unwrap_err();
        let start = Instant::now();
        take(&limiter, 1, Priority::Query, 5_000).await.unwrap();
        assert!(start.elapsed() >= Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn absurd_blocks_are_capped() {
        let limiter = limiter(10, 0);
        limiter.block("a", Duration::MAX);
        let error = take(&limiter, 1, Priority::Query, 0).await.unwrap_err();
        assert_eq!(error.retry_after, Some(MAX_BLOCK));
    }
}
