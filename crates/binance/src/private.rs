//! Requests that need an API key.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cex_core::{Error, ErrorKind, OrderTicket, Rejection, SubmitOutcome, Timestamp};
use cex_runtime::{Bytes, Charge, Priority, Request, SendFailure};
use secrecy::ExposeSecret;
use serde::Deserialize;
use tokio::time::{Instant, timeout};

use crate::client::{Credentials, Usdm};
use crate::error::{self, decode};
use crate::sign::sign;
use cex_runtime::Query;

const RECV_WINDOW_MS: u32 = 5_000;
/// How often the clock is synchronized while requests are being signed.
const SYNC_INTERVAL: Duration = Duration::from_secs(600);
/// How long to try to correct an offset before using it anyway.
const CORRECTION_LIMIT: Duration = Duration::from_secs(1);
/// Responses slower than this are too inaccurate to replace a good offset.
const MAX_ROUND_TRIP: Duration = Duration::from_secs(1);

/// State of clock synchronization.
#[derive(Default)]
pub(crate) struct SyncState {
    /// Held while requests wait for a synchronization.
    running: tokio::sync::Mutex<()>,
    status: Mutex<SyncStatus>,
}

#[derive(Default)]
struct SyncStatus {
    /// Last success, or the start of a background synchronization.
    at: Option<Instant>,
    /// Whether the venue has refused the current offset.
    wrong: bool,
    /// Finished attempts, and how the last one failed.
    attempts: u64,
    failure: Option<Error>,
}

impl SyncState {
    fn status(&self) -> MutexGuard<'_, SyncStatus> {
        self.status.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Method {
    Get,
    Post,
    Put,
    Delete,
}

impl Method {
    fn request(self, url: String) -> Request {
        match self {
            Self::Get => Request::get(url),
            Self::Post => Request::post(url),
            Self::Put => Request::put(url),
            Self::Delete => Request::delete(url),
        }
    }
}

/// Why a request that changes something was not confirmed.
#[derive(Debug)]
pub(crate) enum Failure {
    NotSent(Error),
    Rejected(Error),
    Unknown(Error),
}

/// Turns the result of a request into an outcome.
pub(crate) fn outcome<T>(result: Result<T, Failure>, ticket: OrderTicket) -> SubmitOutcome<T> {
    match result {
        Ok(value) => SubmitOutcome::Accepted(value),
        Err(Failure::NotSent(error)) => SubmitOutcome::NotSent(error),
        Err(Failure::Rejected(error)) => SubmitOutcome::Rejected(Rejection(error)),
        Err(Failure::Unknown(error)) => {
            tracing::warn!(%error, "the outcome of an order request is unknown");
            SubmitOutcome::Unknown(ticket)
        }
    }
}

/// Longest accepted time limit.
const MAX_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

fn remaining(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

impl Usdm {
    /// Synchronizes the clock used for signatures.
    ///
    /// This happens automatically before the first signed request. Call it at
    /// startup to keep that delay out of the first order.
    ///
    /// # Errors
    ///
    /// Fails when the server time cannot be fetched.
    pub async fn sync_time(&self) -> Result<(), Error> {
        self.sync_within(self.inner.config.timeout).await
    }

    async fn sync_within(&self, limit: Duration) -> Result<(), Error> {
        let result = self.fetch_time(limit).await;
        let mut status = self.inner.sync.status();
        status.attempts += 1;
        status.failure = result.as_ref().err().cloned();
        // After a failure the old offset is as good as it gets. If it is
        // still wrong, the next response says so.
        status.wrong = false;
        if result.is_ok() {
            status.at = Some(Instant::now());
        }
        result
    }

    async fn fetch_time(&self, limit: Duration) -> Result<(), Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ServerTime {
            server_time: i64,
        }
        let sent = Mutex::new(Instant::now());
        let url = Query::new().url(&self.inner.config.endpoints.rest, "/fapi/v1/time");
        let build = || {
            // Measure from the actual attempt, not from the rate limit wait.
            *sent.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
            Ok(Request::get(url.clone()))
        };
        let charges = [self.weight(1)];
        // Cancellations wait for this, so it goes first.
        let executor = &self.inner.executor;
        let response = executor
            .query(&charges, Priority::Cancel, limit, build)
            .await?;
        let time: ServerTime = decode(&self.accept(response)?)?;
        let sent = *sent.lock().unwrap_or_else(PoisonError::into_inner);
        let status = self.inner.sync.status();
        let usable = status.at.is_some() && !status.wrong;
        if !usable || sent.elapsed() <= MAX_ROUND_TRIP {
            self.inner.clock.sync(Timestamp(time.server_time), sent);
        }
        Ok(())
    }

    /// Makes sure that the clock follows the venue.
    pub(crate) async fn ensure_clock(&self, deadline: Instant) -> Result<(), Error> {
        let sync = &self.inner.sync;
        let (seen, usable) = {
            let mut status = sync.status();
            match status.at {
                Some(at) if !status.wrong => {
                    if at.elapsed() > SYNC_INTERVAL {
                        // The old offset is still good enough, so do not wait.
                        status.at = Some(Instant::now());
                        self.sync_in_background();
                    }
                    return Ok(());
                }
                at => (status.attempts, at.is_some()),
            }
        };
        let limit = remaining(deadline);
        let limit = if usable {
            limit.min(CORRECTION_LIMIT)
        } else {
            limit
        };
        let attempt = async {
            let _running = sync.running.lock().await;
            {
                let status = sync.status();
                if status.attempts != seen {
                    // Somebody else has just tried.
                    return status.failure.clone().map_or(Ok(()), Err);
                }
            }
            self.sync_within(limit).await
        };
        let result = timeout(limit, attempt).await.unwrap_or_else(|_| {
            let message = "the venue time could not be fetched in time";
            Err(Error::new(ErrorKind::Timeout, message))
        });
        match result {
            Err(error) if usable => {
                tracing::warn!(%error, "could not correct the clock");
                Ok(())
            }
            result => result,
        }
    }

    /// Synchronizes the clock unless that has happened before.
    pub(crate) async fn sync_time_once(&self) -> Result<(), Error> {
        self.ensure_clock(self.deadline()).await
    }

    fn sync_in_background(&self) {
        let client = self.clone();
        tokio::spawn(async move {
            if let Err(error) = client.sync_time().await {
                tracing::warn!(%error, "could not synchronize the clock");
            }
        });
    }

    fn deadline(&self) -> Instant {
        // Limits beyond a day are pointless and could overflow.
        Instant::now() + self.inner.config.timeout.min(MAX_TIMEOUT)
    }

    pub(crate) fn credentials(&self) -> Result<&Credentials, Error> {
        self.inner.config.credentials.as_ref().ok_or_else(|| {
            let message = "this request needs an API key";
            Error::new(ErrorKind::Authentication, message)
        })
    }

    fn signed_request(&self, method: Method, path: &str, query: &Query) -> Result<Request, Error> {
        let credentials = self.credentials()?;
        let query = query
            .clone()
            .with("recvWindow", RECV_WINDOW_MS)
            .with("timestamp", self.now().0);
        let signature = sign(credentials.secret.expose_secret(), query.as_str());
        let url = query
            .with("signature", signature)
            .url(&self.inner.config.endpoints.rest, path);
        Ok(method
            .request(url)
            .header("x-mbx-apikey", credentials.key.expose_secret()))
    }

    /// Sends a signed request that may be repeated safely.
    pub(crate) async fn signed(
        &self,
        method: Method,
        path: &str,
        query: Query,
        weight: u32,
    ) -> Result<Bytes, Error> {
        self.signed_with(Priority::Query, method, path, query, weight)
            .await
    }

    /// Like [`Usdm::signed`], with a choice of priority.
    pub(crate) async fn signed_with(
        &self,
        priority: Priority,
        method: Method,
        path: &str,
        query: Query,
        weight: u32,
    ) -> Result<Bytes, Error> {
        let deadline = self.deadline();
        self.credentials()?;
        let mut first = true;
        loop {
            self.ensure_clock(deadline).await?;
            let build = || self.signed_request(method, path, &query);
            let charges = [self.weight(weight)];
            let executor = &self.inner.executor;
            let response = executor
                .query(&charges, priority, remaining(deadline), build)
                .await?;
            match self.accept(response) {
                Err(error) if self.noticed_wrong_time(&error) && first => first = false,
                result => return result,
            }
        }
    }

    /// Sends a request that is identified by the key alone and may be repeated
    /// safely.
    pub(crate) async fn keyed(&self, method: Method, path: &str) -> Result<Bytes, Error> {
        let key = self.credentials()?.key.expose_secret();
        let url = Query::new().url(&self.inner.config.endpoints.rest, path);
        let build = || Ok(method.request(url.clone()).header("x-mbx-apikey", key));
        let charges = [self.weight(1)];
        let timeout = self.inner.config.timeout;
        // Losing the order events is worse than delaying a query.
        let executor = &self.inner.executor;
        let response = executor
            .query(&charges, Priority::Order, timeout, build)
            .await?;
        self.accept(response)
    }

    /// Sends a signed request exactly once.
    pub(crate) async fn mutate(
        &self,
        method: Method,
        path: &str,
        query: Query,
        charges: &[Charge],
        priority: Priority,
    ) -> Result<Bytes, Failure> {
        self.credentials().map_err(Failure::NotSent)?;
        let deadline = self.deadline();
        self.ensure_clock(deadline)
            .await
            .map_err(Failure::NotSent)?;
        let build = || self.signed_request(method, path, &query);
        let response = self
            .inner
            .executor
            .mutate(charges, priority, remaining(deadline), build)
            .await
            .map_err(|failure| match failure {
                SendFailure::NotSent(error) => Failure::NotSent(error),
                SendFailure::Unknown(error) => Failure::Unknown(error),
            })?;
        self.observe(&response);
        if (200..300).contains(&response.status) {
            return Ok(response.body);
        }
        let failure = error::refusal(&response);
        if let Failure::Rejected(error) = &failure {
            self.noticed_wrong_time(error);
            // Orders have no weight, so only the code tells what was exceeded.
            if let (Some("-1003"), Some(pause)) = (error.venue_code.as_deref(), error.retry_after) {
                let limiter = self.inner.executor.limiter();
                limiter.block(&self.inner.limits.weight, pause);
            }
        }
        Err(failure)
    }

    /// Charges of one order. It has no weight, but must not be sent while the
    /// address is banned.
    pub(crate) fn order_charges(&self) -> [Charge; 3] {
        let limits = &self.inner.limits;
        [
            self.weight(0),
            Charge::new(limits.orders_10s.clone(), 1),
            Charge::new(limits.orders_1m.clone(), 1),
        ]
    }

    /// Schedules a synchronization if the venue disagreed with our clock.
    fn noticed_wrong_time(&self, error: &Error) -> bool {
        let wrong = error.venue_code.as_deref() == Some("-1021");
        if wrong {
            self.inner.sync.status().wrong = true;
        }
        wrong
    }
}
