//! Rate-limited request execution.

use std::sync::Arc;
use std::time::Duration;

use cex_core::{Error, ErrorKind};
use tokio::time::Instant;

use crate::{Charge, Http, Limiter, Priority, Request, Response, SendFailure};

/// Sends requests within the rate limits.
///
/// Clients on different routes can share one [`Limiter`] when the venue counts
/// them together.
#[derive(Clone, Debug)]
pub struct Executor {
    http: Http,
    limiter: Arc<Limiter>,
}

impl Executor {
    /// Combines a connection pool with rate limits.
    pub fn new(http: Http, limiter: Arc<Limiter>) -> Self {
        Self { http, limiter }
    }

    /// Returns the rate limits.
    pub fn limiter(&self) -> &Limiter {
        &self.limiter
    }

    /// Sends a request that changes nothing, retrying once when the connection
    /// fails or the venue reports a server error.
    ///
    /// `timeout` covers rate limit waits and both attempts. `build` runs right
    /// before each attempt, so signatures are always fresh.
    ///
    /// # Errors
    ///
    /// Fails when no complete response arrives. Error statuses are returned as
    /// responses.
    pub async fn query(
        &self,
        charges: &[Charge],
        priority: Priority,
        timeout: Duration,
        build: impl Fn() -> Result<Request, Error>,
    ) -> Result<Response, Error> {
        let deadline = deadline_after(timeout);
        let first = self.attempt(charges, priority, deadline, &build).await;
        let transient = match &first {
            Ok(response) => response.status >= 500,
            Err(Attempt::Refused(_)) => false,
            Err(Attempt::Failed(_)) => true,
        };
        let pause = Duration::from_millis(fastrand::u64(100..300));
        if !transient || Instant::now() + pause >= deadline {
            return first.map_err(Attempt::into_error);
        }
        tokio::time::sleep(pause).await;
        match self.attempt(charges, priority, deadline, &build).await {
            // The first result says more than "no time left for a retry".
            Err(Attempt::Refused(_)) => first,
            second => second,
        }
        .map_err(Attempt::into_error)
    }

    /// Sends a request that changes something, exactly once.
    ///
    /// `timeout` covers the rate limit wait and the request. `build` runs after
    /// the wait, so signatures are always fresh.
    ///
    /// # Errors
    ///
    /// Says whether the request may have reached the venue. Error statuses are
    /// returned as responses.
    pub async fn mutate(
        &self,
        charges: &[Charge],
        priority: Priority,
        timeout: Duration,
        build: impl FnOnce() -> Result<Request, Error>,
    ) -> Result<Response, SendFailure> {
        let deadline = deadline_after(timeout);
        self.attempt(charges, priority, deadline, build)
            .await
            .map_err(|failure| match failure {
                Attempt::Refused(error) => SendFailure::NotSent(error),
                Attempt::Failed(failure) => failure,
            })
    }

    async fn attempt(
        &self,
        charges: &[Charge],
        priority: Priority,
        deadline: Instant,
        build: impl FnOnce() -> Result<Request, Error>,
    ) -> Result<Response, Attempt> {
        let started = Instant::now();
        self.limiter
            .acquire(charges, priority, deadline)
            .await
            .map_err(Attempt::Refused)?;
        let waited = started.elapsed();
        let request = build().map_err(Attempt::Refused)?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let message = "no time was left to send the request";
            return Err(Attempt::Refused(Error::new(ErrorKind::Timeout, message)));
        }
        let result = self
            .http
            .send_observed(request, remaining, |head| {
                let Some(pause) = requested_pause(head) else {
                    return;
                };
                // A ban concerns every limit, anything else what was used.
                let banned = head.status == 418;
                for charge in charges.iter().filter(|c| banned || c.units() > 0) {
                    self.limiter.block(charge.key(), pause);
                }
            })
            .await;
        let elapsed = started.elapsed() - waited;
        match &result {
            Ok(response) => {
                tracing::debug!(?priority, ?waited, ?elapsed, status = response.status);
            }
            Err(failure) => tracing::debug!(?priority, ?waited, ?elapsed, ?failure),
        }
        result.map_err(Attempt::Failed)
    }
}

/// Longest accepted timeout, so that adding it to the current time is safe.
const MAX_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

fn deadline_after(timeout: Duration) -> Instant {
    Instant::now() + timeout.min(MAX_TIMEOUT)
}

enum Attempt {
    /// Stopped before reaching the network.
    Refused(Error),
    Failed(SendFailure),
}

impl Attempt {
    fn into_error(self) -> Error {
        match self {
            Self::Refused(error) => error,
            Self::Failed(failure) => failure.into_error(),
        }
    }
}

fn requested_pause(response: &Response) -> Option<Duration> {
    // Binance answers 418 while an address is banned.
    if !matches!(response.status, 418 | 429) {
        return None;
    }
    let seconds = response.header("retry-after")?.trim().parse().ok()?;
    Some(Duration::from_secs(seconds))
}
