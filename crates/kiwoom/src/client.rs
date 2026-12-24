//! Connection to the venue.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cex_core::{EquityInstrument, Error, ErrorKind, InstrumentId, Timestamp, Venue, VenueId};
use cex_krx::token::{self, Issuer, Tokens};
use cex_krx::wire::{MAX_PAGES, decode, too_many_pages};
use cex_krx::{Credentials, Date, MemoryStore, Token, TokenStore, correct_clock, hub};
use cex_runtime::{
    Bytes, Charge, Clock, Executor, Failure, Http, HttpConfig, Limiter, Priority, Request, Rule,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::error;
use crate::trade::KiwoomOptions;

/// Longest accepted time limit.
const MAX_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);
/// Requests can arrive closer together than they were sent.
const WINDOW: Duration = Duration::from_millis(1100);
/// Shortest time between two tokens. Several programs that take each other's
/// tokens away must not flood the venue.
const ISSUE_INTERVAL: Duration = Duration::from_secs(10);

/// Which Kiwoom to talk to. There is deliberately no default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Environment {
    /// Real money.
    Live,
    /// Paper trading (모의투자). It has its own app keys, executes orders only
    /// at the KRX and answers each function once per second.
    Paper,
}

impl Environment {
    /// Returns the venue identifier. Instruments and tickets of one
    /// environment are refused by the other.
    pub const fn venue_id(self) -> VenueId {
        match self {
            Self::Live => VenueId::new("kiwoom"),
            Self::Paper => VenueId::new("kiwoom-paper"),
        }
    }

    fn endpoints(self) -> Endpoints {
        let host = match self {
            Self::Live => "api.kiwoom.com",
            Self::Paper => "mockapi.kiwoom.com",
        };
        Endpoints {
            rest: format!("https://{host}"),
            stream: format!("wss://{host}:10000"),
        }
    }
}

/// Base URLs without trailing slashes.
#[derive(Clone, Debug)]
pub struct Endpoints {
    /// REST API.
    pub rest: String,
    /// Real-time data.
    pub stream: String,
}

/// Client settings.
#[derive(Clone)]
pub struct Config {
    /// Which Kiwoom to talk to.
    pub environment: Environment,
    /// Base URLs, preset for the environment.
    pub endpoints: Endpoints,
    /// App key. It belongs to one account and works only from the addresses
    /// registered at Kiwoom.
    pub credentials: Credentials,
    /// Where access tokens are kept. The default forgets them when the client
    /// is dropped. Use one store for all clients of an app key.
    pub tokens: Arc<dyn TokenStore>,
    /// Replaces the limits of all functions. `None` uses the published ones.
    pub requests_per_second: Option<u32>,
    /// Connection settings, including the local address.
    pub http: HttpConfig,
    /// Time limit of each call, including rate limit waits and retries.
    pub timeout: Duration,
}

impl Config {
    /// Creates settings.
    pub fn new(environment: Environment, credentials: Credentials) -> Self {
        Self {
            environment,
            endpoints: environment.endpoints(),
            credentials,
            tokens: Arc::new(MemoryStore::default()),
            requests_per_second: None,
            http: HttpConfig::default(),
            timeout: Duration::from_secs(10),
        }
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("environment", &self.environment)
            .field("endpoints", &self.endpoints)
            .field("requests_per_second", &self.requests_per_second)
            .field("http", &self.http)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

/// Function of the venue.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Call {
    path: &'static str,
    id: &'static str,
    /// Published limit.
    per_second: u32,
}

impl Call {
    pub(crate) const fn new(path: &'static str, id: &'static str, per_second: u32) -> Self {
        Self {
            path,
            id,
            per_second,
        }
    }
}

const TOKEN: Call = Call::new("/oauth2/token", "au10001", 5);

/// A page of a result.
pub(crate) struct Page {
    pub(crate) body: Bytes,
    /// Continues the result, if there is more.
    pub(crate) next: Option<String>,
}

pub(crate) struct Inner {
    pub(crate) config: Config,
    pub(crate) venue: VenueId,
    pub(crate) hub: hub::Connection,
    /// Last day on which the market was seen trading.
    pub(crate) traded: Mutex<Option<Date>>,
    tokens: Tokens,
    executor: Executor,
    clock: Clock,
    /// Prefix of the rate limits of this app key.
    name: String,
}

/// Kiwoom Securities client. Clones share one connection pool.
#[derive(Clone)]
pub struct Kiwoom {
    pub(crate) inner: Arc<Inner>,
}

impl fmt::Debug for Kiwoom {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Kiwoom")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl Kiwoom {
    /// Creates a client with its own rate limits.
    ///
    /// # Errors
    ///
    /// Fails when the TLS setup of the system cannot be used.
    pub fn new(config: Config) -> Result<Self, Error> {
        Self::with_limiter(config, Arc::new(Limiter::new()))
    }

    /// Creates a client that counts against shared rate limits. Use one
    /// limiter for all clients of the same app key.
    ///
    /// # Errors
    ///
    /// Fails when the TLS setup of the system cannot be used.
    pub fn with_limiter(config: Config, limiter: Arc<Limiter>) -> Result<Self, Error> {
        let venue = config.environment.venue_id();
        let name = format!("{venue}-{}", config.credentials.fingerprint());
        let executor = Executor::new(Http::new(config.http.clone())?, limiter);
        Ok(Self {
            inner: Arc::new(Inner {
                tokens: Tokens::new(
                    name.clone(),
                    config.tokens.clone(),
                    config.timeout.min(MAX_TIMEOUT),
                    ISSUE_INTERVAL,
                ),
                venue,
                hub: hub::Connection::default(),
                traded: Mutex::default(),
                config,
                executor,
                clock: Clock::new(),
                name,
            }),
        })
    }

    /// Returns the charge for a function, which has a limit of its own.
    fn charge(&self, call: Call) -> Charge {
        let config = &self.inner.config;
        let published = match config.environment {
            Environment::Live => call.per_second,
            Environment::Paper => 1,
        };
        let key: Arc<str> = format!("{}:{}", self.inner.name, call.id).into();
        let rule = Rule {
            limit: config.requests_per_second.unwrap_or(published),
            window: WINDOW,
            reserve: 0,
        };
        self.inner.executor.limiter().set_rule(key.clone(), rule);
        Charge::new(key, 1)
    }

    pub(crate) fn today(&self) -> Date {
        Date::of(self.now())
    }

    pub(crate) fn timeout(&self) -> Duration {
        self.inner.config.timeout.min(MAX_TIMEOUT)
    }

    pub(crate) fn deadline(&self) -> Instant {
        Instant::now() + self.timeout()
    }

    fn request(&self, call: Call, body: &Value, token: &Token) -> Request {
        Request::post(format!("{}{}", self.inner.config.endpoints.rest, call.path))
            .header("content-type", "application/json;charset=UTF-8")
            .header("authorization", format!("Bearer {}", token.expose()))
            .header("api-id", call.id)
            .body(body.to_string())
    }

    /// Asks for something that changes nothing.
    pub(crate) async fn query<T: DeserializeOwned>(
        &self,
        call: Call,
        priority: Priority,
        body: &Value,
    ) -> Result<T, Error> {
        let page = self.page(self.deadline(), call, priority, body, None);
        decode(&page.await?.body)
    }

    /// Asks for all pages of a result.
    pub(crate) async fn query_all<T: DeserializeOwned>(
        &self,
        deadline: Instant,
        call: Call,
        priority: Priority,
        body: &Value,
    ) -> Result<Vec<T>, Error> {
        let mut pages = Vec::new();
        let mut next = None;
        for _ in 0..MAX_PAGES {
            let page = self.page(deadline, call, priority, body, next.as_deref());
            let page = page.await?;
            pages.push(decode(&page.body)?);
            next = page.next;
            if next.is_none() {
                return Ok(pages);
            }
        }
        Err(too_many_pages())
    }

    /// Asks for one page. `next` continues an earlier one.
    pub(crate) async fn page(
        &self,
        deadline: Instant,
        call: Call,
        priority: Priority,
        body: &Value,
        next: Option<&str>,
    ) -> Result<Page, Error> {
        let charges = [self.charge(call)];
        let mut retried = false;
        loop {
            let token = token::current(self, deadline).await?;
            let build = || {
                let request = self.request(call, body, &token);
                Ok(match next {
                    Some(next) => request.header("cont-yn", "Y").header("next-key", next),
                    None => request,
                })
            };
            let executor = &self.inner.executor;
            let response = executor
                .query(&charges, priority, remaining(deadline), build)
                .await?;
            correct_clock(&self.inner.clock, &response);
            match error::check(&response) {
                Ok(()) => {
                    let more = response.header("cont-yn") == Some("Y");
                    let next = response.header("next-key").filter(|_| more);
                    return Ok(Page {
                        next: next.map(str::to_owned),
                        body: response.body,
                    });
                }
                Err(error) if error::concerns_token(&error) => {
                    self.inner.tokens.reject(&token);
                    if retried {
                        return Err(error);
                    }
                    retried = true;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Sends a request that changes something exactly once.
    pub(crate) async fn mutate(
        &self,
        call: Call,
        priority: Priority,
        body: &Value,
    ) -> Result<Bytes, Failure> {
        let deadline = self.deadline();
        let token = token::current(self, deadline)
            .await
            .map_err(Failure::NotSent)?;
        let charges = [self.charge(call)];
        let build = || Ok(self.request(call, body, &token));
        let executor = &self.inner.executor;
        let response = executor
            .mutate(&charges, priority, remaining(deadline), build)
            .await?;
        correct_clock(&self.inner.clock, &response);
        match error::check_change(&response) {
            Ok(()) => Ok(response.body),
            Err(failure) => {
                if let Failure::Rejected(error) = &failure
                    && error::concerns_token(error)
                {
                    self.inner.tokens.reject(&token);
                }
                Err(failure)
            }
        }
    }

    /// Returns the code, or refuses instruments of other venues.
    pub(crate) fn code<'a>(&self, id: &'a InstrumentId) -> Result<&'a str, Error> {
        if id.venue == self.inner.venue {
            return Ok(&id.code);
        }
        let message = format!("{id} does not belong to {}", self.inner.venue);
        Err(Error::new(ErrorKind::Validation, message))
    }
}

impl Issuer for Kiwoom {
    fn tokens(&self) -> &Tokens {
        &self.inner.tokens
    }

    fn now(&self) -> Timestamp {
        self.inner.clock.now()
    }

    async fn issue(&self, limit: Duration) -> Result<Token, Error> {
        #[derive(Deserialize)]
        struct Issued {
            token: String,
            expires_dt: String,
        }
        let config = &self.inner.config;
        let body = json!({
            "grant_type": "client_credentials",
            "appkey": config.credentials.expose_key(),
            "secretkey": config.credentials.expose_secret(),
        })
        .to_string();
        let url = format!("{}{}", config.endpoints.rest, TOKEN.path);
        let build = || {
            let request = Request::post(url.clone()).body(body.clone());
            Ok(request.header("content-type", "application/json;charset=UTF-8"))
        };
        let charges = [self.charge(TOKEN)];
        let response = self
            .inner
            .executor
            .query(&charges, Priority::Cancel, limit, build)
            .await?;
        correct_clock(&self.inner.clock, &response);
        error::check(&response)?;
        let issued: Issued = decode(&response.body)?;
        let expires = issued.expires_dt.split_at_checked(8);
        let expires = expires.and_then(|(date, time)| Date::parse(date)?.time(time));
        let expires = expires.ok_or_else(|| {
            Error::new(ErrorKind::Decode, "the token has an unexpected expiry time")
        })?;
        Ok(Token::new(issued.token, expires))
    }
}

impl Venue for Kiwoom {
    type Instrument = EquityInstrument;
    type OrderOptions = KiwoomOptions;

    fn id(&self) -> VenueId {
        self.inner.venue.clone()
    }
}

fn remaining(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}
