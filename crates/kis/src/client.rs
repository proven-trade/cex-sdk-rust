//! Connection to the venue.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use cex_core::{EquityInstrument, Error, ErrorKind, InstrumentId, Timestamp, Venue, VenueId};
use cex_krx::token::{self, Issuer, Tokens};
use cex_krx::wire::decode;
use cex_krx::{Credentials, Date, MemoryStore, Token, TokenStore, correct_clock, hub};
use cex_runtime::{
    Bytes, Charge, Clock, Executor, Failure, Http, HttpConfig, Limiter, Priority, Query, Request,
    Rule,
};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::catalog::Listings;
use crate::error;
use crate::session::Calendar;
use crate::trade::KisOptions;

/// The venue issues one token per minute.
const ISSUE_INTERVAL: Duration = Duration::from_secs(60);
/// Longest accepted time limit.
pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

/// Which KIS to talk to. There is deliberately no default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Environment {
    /// Real money.
    Live,
    /// Paper trading (모의투자). It has its own app keys and accounts, and lacks
    /// some functions.
    Paper,
}

impl Environment {
    /// Returns the venue identifier. Instruments and tickets of one
    /// environment are refused by the other.
    pub const fn venue_id(self) -> VenueId {
        match self {
            Self::Live => VenueId::new("kis"),
            Self::Paper => VenueId::new("kis-paper"),
        }
    }

    fn endpoints(self) -> Endpoints {
        let rest = match self {
            Self::Live => "https://openapi.koreainvestment.com:9443",
            Self::Paper => "https://openapivts.koreainvestment.com:29443",
        };
        // The venue does not offer an encrypted connection.
        let stream = match self {
            Self::Live => "ws://ops.koreainvestment.com:21000",
            Self::Paper => "ws://ops.koreainvestment.com:31000",
        };
        Endpoints {
            rest: rest.into(),
            stream: stream.into(),
            master: "https://new.real.download.dws.co.kr/common/master".into(),
        }
    }
}

/// Base URLs without trailing slashes.
#[derive(Clone, Debug)]
pub struct Endpoints {
    /// REST API.
    pub rest: String,
    /// Real-time data. KIS offers no encrypted connection, see
    /// [`OrderEvents`](cex_core::OrderEvents) of [`Kis`].
    pub stream: String,
    /// Product lists, which are the same for all environments.
    pub master: String,
}

/// Securities account. `Debug` does not show it.
#[derive(Clone)]
pub struct Account {
    pub(crate) number: String,
    pub(crate) product: String,
}

impl Account {
    /// Creates an account from the first eight digits of its number and the
    /// two-digit product code, which is usually `01`.
    ///
    /// # Errors
    ///
    /// Fails when a part has another format.
    pub fn new(number: impl Into<String>, product: impl Into<String>) -> Result<Self, Error> {
        let (number, product) = (number.into(), product.into());
        let digits = |text: &str, count| {
            text.len() == count && text.bytes().all(|byte| byte.is_ascii_digit())
        };
        if digits(&number, 8) && digits(&product, 2) {
            return Ok(Self { number, product });
        }
        let message = "an account needs eight digits and a two-digit product code";
        Err(Error::new(ErrorKind::Validation, message))
    }
}

impl fmt::Debug for Account {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Account").finish_non_exhaustive()
    }
}

/// Client settings.
#[derive(Clone)]
pub struct Config {
    /// Which KIS to talk to.
    pub environment: Environment,
    /// Base URLs, preset for the environment.
    pub endpoints: Endpoints,
    /// App key. Even market data needs one.
    pub credentials: Credentials,
    /// Account for orders and balances. Market data works without one.
    pub account: Option<Account>,
    /// User name of the trading program (HTS ID), needed only for order events.
    pub hts_id: Option<String>,
    /// Where access tokens are kept. The default forgets them when the client
    /// is dropped. Use one store for all clients of an app key, because the
    /// venue limits how often tokens are issued.
    pub tokens: Arc<dyn TokenStore>,
    /// Requests per second for the app key, preset for the environment.
    pub requests_per_second: u32,
    /// Connection settings, including the local address.
    pub http: HttpConfig,
    /// Time limit of each call, including rate limit waits and retries.
    pub timeout: Duration,
}

impl Config {
    /// Creates settings without an account.
    pub fn new(environment: Environment, credentials: Credentials) -> Self {
        Self {
            environment,
            endpoints: environment.endpoints(),
            credentials,
            account: None,
            hts_id: None,
            tokens: Arc::new(MemoryStore::default()),
            requests_per_second: match environment {
                Environment::Live => 18,
                Environment::Paper => 1,
            },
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
#[derive(Clone, Copy)]
pub(crate) struct Call {
    pub(crate) path: &'static str,
    /// Transaction identifiers. Paper trading lacks some functions.
    pub(crate) live: &'static str,
    pub(crate) paper: Option<&'static str>,
}

/// One part of a result.
pub(crate) struct Page {
    pub(crate) body: Bytes,
    /// Whether another part follows.
    pub(crate) more: bool,
}

pub(crate) struct Inner {
    pub(crate) config: Config,
    pub(crate) executor: Executor,
    pub(crate) venue: VenueId,
    pub(crate) tokens: Tokens,
    pub(crate) listings: Mutex<Option<Arc<Listings>>>,
    pub(crate) calendar: Mutex<Option<Calendar>>,
    /// The real-time session.
    pub(crate) hub: hub::Connection,
    /// Rate limit of keys for real-time sessions.
    pub(crate) approvals: Arc<str>,
    clock: Clock,
    /// Rate limit of the app key.
    requests: Arc<str>,
    /// Rate limit of access tokens.
    issues: Arc<str>,
}

/// Korea Investment & Securities client. Clones share one connection pool.
#[derive(Clone)]
pub struct Kis {
    pub(crate) inner: Arc<Inner>,
}

impl fmt::Debug for Kis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Kis")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl Kis {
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
        let requests: Arc<str> = format!("{name}:requests").into();
        let issues: Arc<str> = format!("{name}:tokens").into();
        let per_second = |limit, reserve| Rule {
            limit,
            window: Duration::from_secs(1),
            reserve,
        };
        // Cancellations and order lookups must get through a burst of queries.
        let limit = config.requests_per_second;
        limiter.set_rule(
            requests.clone(),
            per_second(limit, limit.div_ceil(5).min(limit / 2)),
        );
        limiter.set_rule(issues.clone(), per_second(1, 0));
        let approvals: Arc<str> = format!("{name}:approvals").into();
        limiter.set_rule(approvals.clone(), per_second(1, 0));
        let executor = Executor::new(Http::new(config.http.clone())?, limiter);
        Ok(Self {
            inner: Arc::new(Inner {
                tokens: Tokens::new(
                    name,
                    config.tokens.clone(),
                    config.timeout.min(MAX_TIMEOUT),
                    ISSUE_INTERVAL,
                ),
                issues,
                venue,
                listings: Mutex::default(),
                calendar: Mutex::default(),
                hub: hub::Connection::default(),
                approvals,
                config,
                executor,
                clock: Clock::new(),
                requests,
            }),
        })
    }

    pub(crate) fn deadline(&self) -> Instant {
        Instant::now() + self.inner.config.timeout.min(MAX_TIMEOUT)
    }

    /// Asks for something that changes nothing. `next` continues a result
    /// whose last part had more.
    pub(crate) async fn query(
        &self,
        call: Call,
        priority: Priority,
        query: &Query,
        next: bool,
    ) -> Result<Page, Error> {
        self.query_until(self.deadline(), call, priority, query, next)
            .await
    }

    /// Like [`Kis::query`], for queries that share a time limit.
    pub(crate) async fn query_until(
        &self,
        deadline: Instant,
        call: Call,
        priority: Priority,
        query: &Query,
        next: bool,
    ) -> Result<Page, Error> {
        let transaction = self.transaction(call)?;
        let url = query.url(&self.inner.config.endpoints.rest, call.path);
        let charges = [Charge::new(self.inner.requests.clone(), 1)];
        let mut retried = false;
        loop {
            let token = token::current(self, deadline).await?;
            let build = || {
                let request = self.authorized(Request::get(url.clone()), transaction, &token);
                Ok(match next {
                    true => request.header("tr_cont", "N"),
                    false => request,
                })
            };
            let executor = &self.inner.executor;
            let response = executor
                .query(&charges, priority, remaining(deadline), build)
                .await?;
            correct_clock(&self.inner.clock, &response);
            match error::check(&response) {
                Ok(()) => {
                    let more = matches!(response.header("tr_cont"), Some("F" | "M"));
                    let body = response.body;
                    return Ok(Page { body, more });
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
        let transaction = self.transaction(call).map_err(Failure::NotSent)?;
        let token = token::current(self, deadline)
            .await
            .map_err(Failure::NotSent)?;
        let url = Query::new().url(&self.inner.config.endpoints.rest, call.path);
        let charges = [Charge::new(self.inner.requests.clone(), 1)];
        let build = || {
            let request = Request::post(url).body(body.to_string());
            Ok(self.authorized(request, transaction, &token))
        };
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

    fn transaction(&self, call: Call) -> Result<&'static str, Error> {
        let id = match self.inner.config.environment {
            Environment::Live => Some(call.live),
            Environment::Paper => call.paper,
        };
        id.ok_or_else(|| Error::unsupported("paper trading does not have this function"))
    }

    fn authorized(&self, request: Request, transaction: &str, token: &Token) -> Request {
        let credentials = &self.inner.config.credentials;
        request
            .header("content-type", "application/json; charset=utf-8")
            .header("authorization", format!("Bearer {}", token.expose()))
            .header("appkey", credentials.expose_key())
            .header("appsecret", credentials.expose_secret())
            .header("tr_id", transaction)
            .header("custtype", "P")
    }
}

impl Issuer for Kis {
    fn tokens(&self) -> &Tokens {
        &self.inner.tokens
    }

    fn now(&self) -> Timestamp {
        self.inner.clock.now()
    }

    async fn issue(&self, limit: Duration) -> Result<Token, Error> {
        let inner = &self.inner;
        let credentials = &inner.config.credentials;
        let body = serde_json::json!({
            "grant_type": "client_credentials",
            "appkey": credentials.expose_key(),
            "appsecret": credentials.expose_secret(),
        })
        .to_string();
        let url = format!("{}/oauth2/tokenP", inner.config.endpoints.rest);
        let build = || {
            let request = Request::post(url.clone()).body(body.clone());
            Ok(request.header("content-type", "application/json"))
        };
        let charges = [Charge::new(inner.issues.clone(), 1)];
        // The venue returns the same token when asked twice, so this may be
        // repeated like a query.
        let response = inner
            .executor
            .query(&charges, Priority::Cancel, limit, build)
            .await?;
        correct_clock(&inner.clock, &response);
        if !(200..300).contains(&response.status) {
            let error = error::from_response(&response);
            if error.kind == ErrorKind::RateLimited {
                let limiter = inner.executor.limiter();
                limiter.block(&inner.issues, ISSUE_INTERVAL);
            }
            return Err(error);
        }
        #[derive(Deserialize)]
        struct Issued {
            access_token: String,
            expires_in: i64,
            access_token_token_expired: Option<String>,
        }
        let issued: Issued = decode(&response.body)?;
        let now = self.now().0;
        let expires = now.saturating_add(issued.expires_in.saturating_mul(1000));
        // The venue may have returned an older token. A time in the past can
        // only mean that the clock of this computer is wrong.
        let stated = issued.access_token_token_expired;
        let stated = stated.and_then(|text| korean_time(&text));
        let stated = stated.filter(|stated| stated.0 > now);
        let expires = stated.map_or(expires, |stated| stated.0.min(expires));
        Ok(Token::new(issued.access_token, Timestamp(expires)))
    }
}

/// Reads `YYYY-MM-DD HH:MM:SS`.
fn korean_time(text: &str) -> Option<Timestamp> {
    let (date, time) = text.trim().split_once(' ')?;
    Date::parse(&date.replace('-', ""))?.time(&time.replace(':', ""))
}

impl Venue for Kis {
    type Instrument = EquityInstrument;
    type OrderOptions = KisOptions;

    fn id(&self) -> VenueId {
        self.inner.venue.clone()
    }
}

pub(crate) fn remaining(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}
