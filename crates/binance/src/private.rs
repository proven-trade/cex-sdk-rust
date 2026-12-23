//! Requests that need an API key.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use cex_core::{Error, ErrorKind, OrderTicket, Rejection, SubmitOutcome, Timestamp};
use cex_runtime::{Bytes, Charge, Priority, Request, SendFailure};
use secrecy::ExposeSecret;
use serde::Deserialize;
use tokio::time::Instant;

use crate::client::{Credentials, Query, Usdm};
use crate::error::{self, decode};
use crate::sign::sign;

const RECV_WINDOW_MS: u32 = 5_000;
/// How often the clock is synchronized while requests are being signed.
const SYNC_INTERVAL: Duration = Duration::from_secs(600);

/// When the clock was last synchronized.
#[derive(Default)]
pub(crate) struct SyncState {
    /// Held while the first synchronization runs.
    running: tokio::sync::Mutex<()>,
    at: Mutex<Option<Instant>>,
}

impl SyncState {
    fn get(&self) -> Option<Instant> {
        *self.at.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, at: Option<Instant>) {
        *self.at.lock().unwrap_or_else(PoisonError::into_inner) = at;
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
        let timeout = self.inner.config.timeout;
        let charges = [self.weight(1)];
        let response = self.inner.executor.query(&charges, timeout, build).await?;
        let time: ServerTime = decode(&self.accept(response)?)?;
        let sent = *sent.lock().unwrap_or_else(PoisonError::into_inner);
        self.inner.clock.sync(Timestamp(time.server_time), sent);
        self.inner.sync.set(Some(Instant::now()));
        Ok(())
    }

    /// Makes sure that the clock follows the venue.
    pub(crate) async fn ensure_clock(&self) -> Result<(), Error> {
        let sync = &self.inner.sync;
        match sync.get() {
            None => {
                let _running = sync.running.lock().await;
                if sync.get().is_none() {
                    self.sync_time().await?;
                }
            }
            Some(at) if at.elapsed() > SYNC_INTERVAL => {
                // The old offset is still good enough, so do not wait.
                sync.set(Some(Instant::now()));
                let client = self.clone();
                tokio::spawn(async move {
                    if let Err(error) = client.sync_time().await {
                        tracing::warn!(%error, "could not synchronize the clock");
                    }
                });
            }
            Some(_) => {}
        }
        Ok(())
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
        self.credentials()?;
        let mut first = true;
        loop {
            self.ensure_clock().await?;
            let build = || self.signed_request(method, path, &query);
            let charges = [self.weight(weight)];
            let timeout = self.inner.config.timeout;
            let response = self.inner.executor.query(&charges, timeout, build).await?;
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
        let response = self.inner.executor.query(&charges, timeout, build).await?;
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
        self.ensure_clock().await.map_err(Failure::NotSent)?;
        let build = || self.signed_request(method, path, &query);
        let timeout = self.inner.config.timeout;
        let response = self
            .inner
            .executor
            .mutate(charges, priority, timeout, build)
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
        }
        Err(failure)
    }

    /// Charges of one order against the account's order limits.
    pub(crate) fn order_charges(&self) -> [Charge; 2] {
        let limits = &self.inner.limits;
        [
            Charge::new(limits.orders_10s.clone(), 1),
            Charge::new(limits.orders_1m.clone(), 1),
        ]
    }

    /// Schedules a synchronization if the venue disagreed with our clock.
    fn noticed_wrong_time(&self, error: &Error) -> bool {
        let wrong = error.venue_code.as_deref() == Some("-1021");
        if wrong {
            self.inner.sync.set(None);
        }
        wrong
    }
}
