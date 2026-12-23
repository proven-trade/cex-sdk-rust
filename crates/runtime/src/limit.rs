//! Rolling-window rate limits.

use std::collections::{HashMap, VecDeque};
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cex_core::{Error, ErrorKind};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

/// Longest accepted block. Binance bans addresses for up to three days.
pub(crate) const MAX_BLOCK: Duration = Duration::from_secs(7 * 24 * 60 * 60);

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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Charge {
    key: Arc<str>,
    units: u32,
}

impl Charge {
    /// Creates a charge of `units` against the limit named `key`. A charge of
    /// zero units needs no room, but still respects a block. Limits that
    /// apply per account need the account in their name. Use a label for it, not
    /// the account number.
    pub fn new(key: impl Into<Arc<str>>, units: u32) -> Self {
        Self {
            key: key.into(),
            units,
        }
    }

    /// Returns the name of the limit.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the cost.
    pub fn units(&self) -> u32 {
        self.units
    }
}

/// How far into the reserve a request may go, and who goes first when several
/// wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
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
        if units == 0 {
            return ready;
        }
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

#[derive(Debug)]
struct Waiter {
    id: u64,
    priority: Priority,
    needs: Vec<(Arc<str>, u32)>,
}

#[derive(Debug, Default)]
struct State {
    buckets: HashMap<Arc<str>, Bucket>,
    waiters: Vec<Waiter>,
    next_id: u64,
}

enum Turn {
    Taken,
    /// Nobody is ahead, but there is no room before this time.
    At(Instant),
    /// Somebody is ahead. There is no room before this time either.
    Behind(Instant),
}

impl State {
    /// Takes the units, or says what to wait for. `id` is set for requests
    /// that are already waiting.
    fn try_take(
        &mut self,
        needs: &[(Arc<str>, u32)],
        priority: Priority,
        id: Option<u64>,
    ) -> Result<Turn, Error> {
        let now = Instant::now();
        let mut ready = now;
        for (key, units) in needs {
            let bucket = self
                .buckets
                .get_mut(key)
                .ok_or_else(|| Error::new(ErrorKind::Validation, "unknown rate limit"))?;
            bucket.expire(now);
            let ceiling = bucket.ceiling(priority);
            if *units > ceiling {
                return Err(Error::new(
                    ErrorKind::Validation,
                    "the request can never fit the rate limit",
                ));
            }
            ready = ready.max(bucket.ready_at(*units, ceiling, now));
        }
        let behind = self.waiters.iter().any(|waiter| {
            let first = waiter.priority > priority
                || (waiter.priority == priority && id.is_none_or(|id| waiter.id < id));
            let shares = |(key, units): &(Arc<str>, u32)| {
                *units > 0 && needs.iter().any(|need| need.0 == *key && need.1 > 0)
            };
            first && waiter.needs.iter().any(shares)
        });
        if behind {
            return Ok(Turn::Behind(ready));
        }
        if ready > now {
            return Ok(Turn::At(ready));
        }
        for (key, units) in needs.iter().filter(|need| need.1 > 0) {
            if let Some(bucket) = self.buckets.get_mut(key) {
                bucket.used.push_back((now, *units));
            }
        }
        Ok(Turn::Taken)
    }
}

/// Rate limits shared by every client that counts against the same quota.
///
/// Waiting requests are served by priority, then in order of arrival. Requests
/// that share no limit do not wait for each other.
#[derive(Debug, Default)]
pub struct Limiter {
    state: Mutex<State>,
    /// Signals that a waiter left or a rule changed.
    changed: Notify,
}

impl Limiter {
    /// Creates a limiter without limits.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds or replaces a limit. Usage counted so far is kept.
    pub fn set_rule(&self, key: impl Into<Arc<str>>, rule: Rule) {
        self.lock()
            .buckets
            .entry(key.into())
            .and_modify(|bucket| bucket.rule = rule)
            .or_insert_with(|| Bucket {
                rule,
                used: VecDeque::new(),
                blocked_until: None,
            });
        self.changed.notify_waiters();
    }

    /// Raises the counted usage to what the venue reports. Lower reports are
    /// ignored because they may predate requests still on their way.
    pub fn observe(&self, key: &str, used: u32) {
        let now = Instant::now();
        if let Some(bucket) = self.lock().buckets.get_mut(key) {
            bucket.expire(now);
            let missing = used.saturating_sub(bucket.total());
            if missing > 0 {
                bucket.used.push_back((now, missing));
            }
        }
    }

    /// Stops all requests against a limit for a while. Never shortens an
    /// earlier block, and caps the duration at a week.
    pub fn block(&self, key: &str, duration: Duration) {
        let until = Instant::now() + duration.min(MAX_BLOCK);
        if let Some(bucket) = self.lock().buckets.get_mut(key) {
            bucket.blocked_until = bucket.blocked_until.max(Some(until));
        }
    }

    /// Waits until every charge fits, then takes all of them at once.
    ///
    /// Dropping the future gives up the place in the queue and takes nothing.
    ///
    /// # Errors
    ///
    /// Fails without taking anything when the charges do not fit before
    /// `deadline` ([`ErrorKind::RateLimited`]), at once if that is already
    /// certain, or when they can never fit ([`ErrorKind::Validation`]).
    pub async fn acquire(
        &self,
        charges: &[Charge],
        priority: Priority,
        deadline: Instant,
    ) -> Result<(), Error> {
        let mut needs: Vec<(Arc<str>, u32)> = Vec::with_capacity(charges.len());
        for charge in charges {
            match needs.iter_mut().find(|need| need.0 == charge.key) {
                Some(need) => need.1 = need.1.saturating_add(charge.units),
                None => needs.push((charge.key.clone(), charge.units)),
            }
        }
        let mut place: Option<Place<'_>> = None;
        loop {
            let mut changed = pin!(self.changed.notified());
            // Listen before looking, so that no change is missed.
            changed.as_mut().enable();
            let wake = {
                let mut state = self.lock();
                let id = place.as_ref().map(|place| place.id);
                let (ready, behind) = match state.try_take(&needs, priority, id)? {
                    Turn::Taken => return Ok(()),
                    Turn::At(ready) => (ready, false),
                    Turn::Behind(ready) => (ready, true),
                };
                if ready > deadline || (behind && Instant::now() >= deadline) {
                    return Err(refusal(ready));
                }
                if place.is_none() {
                    let id = state.next_id;
                    state.next_id += 1;
                    state.waiters.push(Waiter {
                        id,
                        priority,
                        needs: needs.clone(),
                    });
                    place = Some(Place { limiter: self, id });
                }
                if behind { deadline } else { ready }
            };
            tokio::select! {
                () = sleep_until(wake) => {}
                () = changed => {}
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A place in the queue, given up on drop.
struct Place<'a> {
    limiter: &'a Limiter,
    id: u64,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.limiter
            .lock()
            .waiters
            .retain(|waiter| waiter.id != self.id);
        self.limiter.changed.notify_waiters();
    }
}

fn refusal(ready: Instant) -> Error {
    let message = "the rate limit does not free up before the deadline";
    let mut error = Error::new(ErrorKind::RateLimited, message);
    error.retry_after = Some(ready.saturating_duration_since(Instant::now()));
    error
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

    #[tokio::test(start_paused = true)]
    async fn a_waiting_cancel_goes_before_waiting_queries() {
        let limiter = Arc::new(limiter(1, 0));
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
        let start = Instant::now();
        let wait = |priority| {
            let limiter = limiter.clone();
            tokio::spawn(async move {
                take(&limiter, 1, priority, 60_000).await.unwrap();
                start.elapsed().as_millis() / 10
            })
        };
        // Queries arrive both before and after the others.
        let mut queries: Vec<_> = (0..10).map(|_| wait(Priority::Query)).collect();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let order = wait(Priority::Order);
        let cancel = wait(Priority::Cancel);
        tokio::time::sleep(Duration::from_millis(100)).await;
        queries.extend((0..10).map(|_| wait(Priority::Query)));
        assert_eq!(cancel.await.unwrap(), 100);
        assert_eq!(order.await.unwrap(), 200);
        for (index, query) in queries.into_iter().enumerate() {
            assert_eq!(query.await.unwrap(), 300 + 100 * index as u128);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn large_requests_are_not_starved_by_small_ones() {
        let limiter = Arc::new(limiter(10, 0));
        let busy = limiter.clone();
        tokio::spawn(async move {
            loop {
                let limiter = busy.clone();
                tokio::spawn(async move { take(&limiter, 1, Priority::Query, 5_000).await });
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        tokio::time::sleep(Duration::from_secs(2)).await;
        take(&limiter, 5, Priority::Query, 5_000).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_waiters_do_not_hold_up_others() {
        let limiter = limiter(1, 0);
        take(&limiter, 1, Priority::Query, 0).await.unwrap();
        let waiting = take(&limiter, 1, Priority::Cancel, 60_000);
        let abandoned = tokio::time::timeout(Duration::from_millis(100), waiting).await;
        assert!(abandoned.is_err());
        take(&limiter, 1, Priority::Query, 1_000).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn keys_can_name_an_account() {
        let limiter = Limiter::new();
        for account in ["one", "two"] {
            let window = Duration::from_secs(1);
            let rule = Rule {
                limit: 1,
                window,
                reserve: 0,
            };
            limiter.set_rule(format!("orders:{account}"), rule);
            let charge = [Charge::new(format!("orders:{account}"), 1)];
            limiter
                .acquire(&charge, Priority::Order, within(0))
                .await
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn free_requests_only_respect_blocks() {
        let limiter = limiter(1, 0);
        let take = async |units, wait| {
            let deadline = Instant::now() + Duration::from_millis(wait);
            let charges = [Charge::new("a", units)];
            limiter.acquire(&charges, Priority::Query, deadline).await
        };
        take(1, 0).await.unwrap();
        take(0, 0).await.unwrap();
        assert!(take(1, 0).await.is_err());
        limiter.block("a", Duration::from_secs(5));
        assert!(take(0, 4_000).await.is_err());
        take(0, 6_000).await.unwrap();
    }
}
