//! API v3 authentication. The URL query is signed as transmitted and contains
//! the entire payload, including for POST and DELETE requests.
use super::{Protocol, Signed, Trading};
use crate::{Client, auth::Session, wire::*};
use cex_core::*;
use cex_runtime::{Failure, Priority, Query, Request, Response};
use hmac::{Hmac, KeyInit, Mac};
use secrecy::ExposeSecret;
use serde_json::Value;
use sha2::Sha256;
use std::{fmt::Write, time::Duration};
use tokio::time::Instant;

const RECV_WINDOW: u32 = 5000;

fn sign(secret: &str, query: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(query.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in mac.finalize().into_bytes() {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

// Preserve documented codes, never include the private request URL or
// arbitrary error text. A gateway response cannot prove an order was refused.
fn decode(api: Protocol, response: &Response) -> Result<Value, Error> {
    let status = response.status;
    let data = serde_json::from_slice::<Value>(&response.body);
    let code = data.as_ref().ok().and_then(|v| num::<i64>(&v["code"]).ok());
    if (200..300).contains(&status) && code.is_none() {
        let v = data.map_err(|_| invalid())?;
        if v.get("code").is_some() {
            return Err(invalid());
        }
        return Ok(v);
    }
    let kind = match (status, api, code) {
        (418 | 429, _, _) => ErrorKind::RateLimited,
        (500..=599, _, _) => ErrorKind::Unavailable,
        (401, _, _) => ErrorKind::Authentication,
        (403, _, _) => ErrorKind::Permission,
        (400, Protocol::Binance, Some(-2013))
        | (400 | 404, Protocol::Mexc, Some(-2011 | 22222)) => ErrorKind::NotFound,
        (400, Protocol::Binance, Some(-1021 | -1022 | -2014 | -2015))
        | (400, Protocol::Mexc, Some(700001..=700003)) => ErrorKind::Authentication,
        (400, Protocol::Mexc, Some(10101)) => ErrorKind::InsufficientBalance,
        (400, Protocol::Binance, Some(-1013 | -1100 | -1102 | -1111 | -1116 | -1117 | -1121)) => {
            ErrorKind::Validation
        }
        _ => ErrorKind::Venue,
    };
    let mut error = Error::new(kind, format!("spot private API HTTP {status}"));
    if let Some(n) = code {
        error = error.with_venue_code(n.to_string());
    }
    Err(error)
}

impl<E: Trading> Client<E, Signed> {
    /// Synchronizes a single clock for all clones. A clock failure occurs
    /// before a private request has been constructed.
    pub(super) async fn sync_time(&self) -> Result<(), Error> {
        let session = self.session()?;
        let mut synced = session.synced.lock().await;
        if synced.is_some_and(|t| t.elapsed() < Duration::from_secs(600)) {
            return Ok(());
        }
        let sent = Instant::now();
        let v = self.inner.get("/api/v3/time", &[]).await?;
        let server = ms(&v["serverTime"])?;
        if server.0 <= 0 || server.0 > 253_402_300_799_999 {
            return Err(invalid());
        }
        self.inner.clock.sync(server, sent);
        *synced = Some(Instant::now());
        Ok(())
    }

    fn signed(&self, session: &Session, path: &str, method: Priority, q: Query) -> Request {
        let q = q
            .with("recvWindow", RECV_WINDOW)
            .with("timestamp", self.inner.now().0);
        let signature = sign(session.keys.secret.expose_secret(), q.as_str());
        let url = q.with("signature", signature).url(&self.inner.url, path);
        let req = match method {
            Priority::Query => Request::get(url),
            Priority::Order => Request::post(url),
            Priority::Cancel => Request::delete(url),
        };
        let key = match E::API {
            Protocol::Binance => "X-MBX-APIKEY",
            Protocol::Mexc => "X-MEXC-APIKEY",
        };
        req.header(key, session.keys.key.expose_secret())
    }

    fn response(&self, session: &Session, r: Response) -> Result<Value, Error> {
        let result = decode(E::API, &r);
        if let Err(e) = &result {
            if e.kind == ErrorKind::RateLimited {
                let seconds = r
                    .header("retry-after")
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(1);
                self.inner
                    .executor
                    .limiter()
                    .block(session.charge.key(), Duration::from_secs(seconds.max(1)));
            }
            // Refresh before the next call, even for a timestamp rejection
            // on a write. Never replay the order.
            if matches!(
                (E::API, e.venue_code.as_deref()),
                (Protocol::Binance, Some("-1021")) | (Protocol::Mexc, Some("700003"))
            ) && let Ok(mut clock) = session.synced.try_lock()
            {
                *clock = None;
            }
        }
        result
    }

    pub(super) async fn read(&self, path: &str, q: Query) -> Result<Value, Error> {
        self.sync_time().await?;
        let session = self.session()?;
        let r = self
            .inner
            .executor
            .query(
                std::slice::from_ref(&session.charge),
                Priority::Query,
                self.inner.timeout,
                || Ok(self.signed(session, path, Priority::Query, q.clone())),
            )
            .await?;
        self.response(session, r)
    }

    pub(super) async fn write(&self, method: Priority, q: Query) -> Result<Value, Failure> {
        self.sync_time().await.map_err(Failure::NotSent)?;
        let session = self.session().map_err(Failure::NotSent)?;
        let r = self
            .inner
            .executor
            .mutate(
                std::slice::from_ref(&session.charge),
                method,
                self.inner.timeout,
                || Ok(self.signed(session, "/api/v3/order", method, q)),
            )
            .await?;
        self.response(session, r).map_err(|e| match e.kind {
            ErrorKind::InsufficientBalance | ErrorKind::Validation => Failure::Rejected(e),
            _ => Failure::Unknown(e),
        })
    }
}
