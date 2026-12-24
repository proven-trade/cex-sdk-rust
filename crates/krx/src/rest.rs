//! Authenticated, rate-limited JSON queries for brokers using the OAuth
//! client credentials grant and form-encoded app keys.

use std::{sync::Arc, time::Duration};

use cex_core::{Error, ErrorKind, InstrumentId, Timestamp, VenueId};
use cex_runtime::{
    Charge, Clock, Executor, Http, HttpConfig, Limiter, Priority, Query, Request, Response, Rule,
};
use serde_json::Value;
use tokio::time::Instant;

use crate::{
    Credentials, MemoryStore, Token, TokenStore, correct_clock,
    token::{self, Issuer, Tokens},
    wire,
};

/// The broker selects the account by app key, including on a shared REST host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Environment {
    /// Real account key.
    Live,
    /// Simulation account key.
    Paper,
}

/// Settings for a single app key.
#[derive(Clone)]
pub struct Config {
    /// Must match the type of app key.
    pub environment: Environment,
    /// App key and secret.
    pub credentials: Credentials,
    /// Override the default base URL for a test server.
    pub rest: Option<String>,
    /// Local address and connection settings.
    pub http: HttpConfig,
    /// Deadline for one page including token acquisition.
    pub timeout: Duration,
    /// Access token cache. Defaults to memory only.
    pub store: Arc<dyn TokenStore>,
}
impl Config {
    /// Creates a configuration. Always specify the environment explicitly.
    pub fn new(environment: Environment, credentials: Credentials) -> Self {
        Self {
            environment,
            credentials,
            rest: None,
            http: HttpConfig::default(),
            timeout: Duration::from_secs(15),
            store: Arc::new(MemoryStore::default()),
        }
    }
}
struct Inner {
    credentials: Credentials,
    rest: String,
    timeout: Duration,
    venue: VenueId,
    tokens: Tokens,
    executor: Executor,
    clock: Clock,
}
/// A session shared by all clones of an adapter.
#[derive(Clone)]
pub struct Session(Arc<Inner>);
impl Session {
    /// Creates a client for this venue and environment.
    pub fn new(
        config: Config,
        venue: VenueId,
        base: &str,
        limiter: Arc<Limiter>,
    ) -> Result<Self, Error> {
        if config.credentials.expose_key().trim().is_empty()
            || config.credentials.expose_secret().trim().is_empty()
        {
            return Err(Error::new(
                ErrorKind::Authentication,
                "missing broker credentials",
            ));
        }
        let name = format!("{venue}-{}", config.credentials.fingerprint());
        let tokens = Tokens::new(name, config.store, config.timeout, Duration::from_secs(60));
        Ok(Self(Arc::new(Inner {
            credentials: config.credentials,
            rest: config.rest.unwrap_or_else(|| base.into()),
            timeout: config.timeout,
            venue,
            tokens,
            executor: Executor::new(Http::new(config.http)?, limiter),
            clock: Clock::new(),
        })))
    }
    /// The environment-specific identifier.
    pub fn id(&self) -> VenueId {
        self.0.venue.clone()
    }
    /// Current broker time.
    pub fn time(&self) -> Timestamp {
        self.now()
    }
    /// Checks a six-character KRX short code before acquiring a token.
    pub fn check(&self, id: &InstrumentId) -> Result<(), Error> {
        if id.venue != self.0.venue
            || id.code.len() != 6
            || !id
                .code
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        {
            return Err(Error::new(
                ErrorKind::Validation,
                "expected a KRX short code from this broker and environment",
            ));
        }
        Ok(())
    }

    fn charge(&self, group: &str, rate: u32) -> Charge {
        let key: Arc<str> = format!("{}:{group}", self.tokens().name()).into();
        self.0.executor.limiter().set_rule(
            key.clone(),
            Rule {
                limit: rate,
                window: Duration::from_secs(1),
                reserve: 0,
            },
        );
        Charge::new(key, 1)
    }

    /// Reads one page. Only use for read-only operations, as transport failures
    /// may result in one retry. Business status is decoded by each adapter.
    pub async fn query(
        &self,
        path: &str,
        group: &str,
        rate: u32,
        headers: &[(&'static str, &str)],
        body: &Value,
    ) -> Result<Response, Error> {
        let deadline = Instant::now() + self.0.timeout.min(Duration::from_secs(86400));
        let body = body.to_string();
        let mut refreshed = false;
        loop {
            let token = token::current(self, deadline).await?;
            let build = || {
                let mut request = Request::post(format!("{}{path}", self.0.rest))
                    .header("content-type", "application/json; charset=UTF-8")
                    .header("authorization", format!("Bearer {}", token.expose()));
                for &(key, value) in headers {
                    request = request.header(key, value)
                }
                Ok(request.body(body.clone()))
            };
            let resp = self
                .0
                .executor
                .query(
                    &[self.charge(group, rate)],
                    Priority::Query,
                    deadline.saturating_duration_since(Instant::now()),
                    build,
                )
                .await?;
            correct_clock(&self.0.clock, &resp);
            if token_rejected(&resp) {
                self.tokens().reject(&token);
                if refreshed {
                    return Err(Error::new(
                        ErrorKind::Authentication,
                        "broker refused a fresh access token",
                    ));
                }
                refreshed = true;
                continue;
            }
            return check_status(resp);
        }
    }
}

// DB returns expired/invalid token codes on both 400 and 403. A normal
// permission error must not cause a token refresh.
fn token_rejected(resp: &Response) -> bool {
    resp.status == 401
        || (matches!(resp.status, 400 | 403)
            && serde_json::from_slice::<Value>(&resp.body).is_ok_and(|v| {
                matches!(
                    v["rsp_cd"].as_str(),
                    Some("IGW00121" | "IGW00122" | "IGW00123")
                )
            }))
}

fn check_status(resp: Response) -> Result<Response, Error> {
    let kind = match resp.status {
        200..=299 => return Ok(resp),
        401 => ErrorKind::Authentication,
        403 => ErrorKind::Permission,
        429 => ErrorKind::RateLimited,
        500..=599 => ErrorKind::Unavailable,
        _ => ErrorKind::Venue,
    };
    Err(Error::new(kind, format!("broker HTTP {}", resp.status)))
}

impl Issuer for Session {
    fn tokens(&self) -> &Tokens {
        &self.0.tokens
    }
    fn now(&self) -> Timestamp {
        self.0.clock.now()
    }
    async fn issue(&self, limit: Duration) -> Result<Token, Error> {
        let credentials = &self.0.credentials;
        let body = Query::new()
            .with("grant_type", "client_credentials")
            .with("appkey", credentials.expose_key())
            .with("appsecretkey", credentials.expose_secret())
            .with("scope", "oob");
        let request = Request::post(format!("{}/oauth2/token", self.0.rest))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(body.as_str().to_owned());
        let result = self
            .0
            .executor
            .mutate(&[self.charge("token", 1)], Priority::Query, limit, || {
                Ok(request)
            })
            .await
            .map_err(|failure| failure.into_error())?;
        let resp = check_status(result)?;
        correct_clock(&self.0.clock, &resp);
        let v: Value = wire::decode(&resp.body)?;
        let value = v["access_token"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Error::new(ErrorKind::Authentication, "missing access token"))?;
        let lifetime: i64 = wire::number(&v["expires_in"])?;
        let expiry = lifetime
            .checked_mul(1000)
            .filter(|n| *n > 0)
            .and_then(|ms| self.now().0.checked_add(ms))
            .ok_or_else(wire::invalid)?;
        Ok(Token::new(value, Timestamp(expiry)))
    }
}

/// One write-only transaction. Its group is independent of the quote budget.
pub struct Mutation<'a> {
    /// REST path.
    pub path: &'a str,
    /// Broker transaction code.
    pub group: &'a str,
    /// Requests per second.
    pub rate: u32,
    /// Additional broker headers.
    pub headers: &'a [(&'static str, &'a str)],
    /// JSON request envelope.
    pub body: Value,
}

impl Session {
    /// Sends an order exactly once, after token acquisition and rate limiting.
    /// A non-success status does not prove whether the broker acted.
    pub async fn mutate(
        &self,
        call: Mutation<'_>,
        day: crate::Date,
        priority: Priority,
    ) -> Result<Value, cex_runtime::Failure> {
        use cex_runtime::Failure;
        let deadline = Instant::now() + self.0.timeout.min(Duration::from_secs(86400));
        let token = token::current(self, deadline)
            .await
            .map_err(Failure::NotSent)?;
        let build = || {
            if crate::Date::of(self.time()) != day {
                return Err(Error::new(
                    ErrorKind::Validation,
                    "order day changed before transmission",
                ));
            }
            let mut request = Request::post(format!("{}{}", self.0.rest, call.path))
                .header("content-type", "application/json; charset=UTF-8")
                .header("authorization", format!("Bearer {}", token.expose()));
            for &(key, value) in call.headers {
                request = request.header(key, value)
            }
            Ok(request.body(call.body.to_string()))
        };
        let response = self
            .0
            .executor
            .mutate(
                &[self.charge(call.group, call.rate)],
                priority,
                deadline.saturating_duration_since(Instant::now()),
                build,
            )
            .await?;
        if token_rejected(&response) {
            self.tokens().reject(&token)
        }
        let resp = check_status(response).map_err(Failure::Unknown)?;
        wire::decode(&resp.body).map_err(Failure::Unknown)
    }
}
