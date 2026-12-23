//! Connection to the venue.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use cex_core::{Error, ErrorKind, InstrumentId, PerpInstrument, Timestamp, Venue, VenueId};
use cex_runtime::{
    Bytes, Charge, Clock, Executor, Http, HttpConfig, Limiter, Priority, Request, Response, Rule,
};
use secrecy::SecretString;

use crate::error;
use crate::market::Listing;
use crate::private::SyncState;
use crate::trade::UsdmOptions;

const MINUTE: Duration = Duration::from_secs(60);
const TEN_SECONDS: Duration = Duration::from_secs(10);

/// Which Binance to talk to. There is deliberately no default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Environment {
    /// Real money.
    Live,
    /// The futures testnet.
    Testnet,
}

impl Environment {
    /// Returns the venue identifier. Instruments and tickets of one
    /// environment are refused by the other.
    pub const fn venue_id(self) -> VenueId {
        match self {
            Self::Live => VenueId::new("binance-usdm"),
            Self::Testnet => VenueId::new("binance-usdm-testnet"),
        }
    }

    fn endpoints(self) -> Endpoints {
        let (rest, ws) = match self {
            Self::Live => ("https://fapi.binance.com", "wss://fstream.binance.com"),
            Self::Testnet => (
                "https://demo-fapi.binance.com",
                "wss://demo-fstream.binance.com",
            ),
        };
        Endpoints {
            rest: rest.into(),
            public_ws: format!("{ws}/public/stream"),
            market_ws: format!("{ws}/market/stream"),
            private_ws: format!("{ws}/private/ws"),
        }
    }
}

/// Base URLs without trailing slashes.
#[derive(Clone, Debug)]
pub struct Endpoints {
    /// REST API.
    pub rest: String,
    /// Order book streams.
    pub public_ws: String,
    /// Trade streams.
    pub market_ws: String,
    /// Account streams.
    pub private_ws: String,
}

/// API key of one account. `Debug` shows only the account label.
#[derive(Clone)]
pub struct Credentials {
    pub(crate) account: String,
    pub(crate) key: SecretString,
    pub(crate) secret: SecretString,
}

impl Credentials {
    /// Creates credentials from an HMAC key pair.
    ///
    /// `account` is a label of your choice. Clients that share a [`Limiter`]
    /// share order limits when their labels are equal.
    pub fn new(
        account: impl Into<String>,
        key: impl Into<String>,
        secret: impl Into<String>,
    ) -> Self {
        Self {
            account: account.into(),
            key: SecretString::from(key.into()),
            secret: SecretString::from(secret.into()),
        }
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("account", &self.account)
            .finish_non_exhaustive()
    }
}

/// Client settings.
#[derive(Clone, Debug)]
pub struct Config {
    /// Which Binance to talk to.
    pub environment: Environment,
    /// Base URLs, preset for the environment.
    pub endpoints: Endpoints,
    /// API key. Public market data works without one.
    pub credentials: Option<Credentials>,
    /// Connection settings, including the local address.
    pub http: HttpConfig,
    /// Time limit of each call, including rate limit waits and retries.
    pub timeout: Duration,
}

impl Config {
    /// Creates settings without credentials.
    pub fn new(environment: Environment) -> Self {
        Self {
            environment,
            endpoints: environment.endpoints(),
            credentials: None,
            http: HttpConfig::default(),
            timeout: Duration::from_secs(10),
        }
    }
}

/// Names of the rate limits that apply to a client.
pub(crate) struct Limits {
    /// Request weight, counted per IP address.
    pub(crate) weight: Arc<str>,
    /// Part of the weight that order book snapshots may use.
    pub(crate) snapshots: Arc<str>,
    /// Orders, counted per account.
    pub(crate) orders_10s: Arc<str>,
    pub(crate) orders_1m: Arc<str>,
}

pub(crate) struct Inner {
    pub(crate) config: Config,
    pub(crate) venue: VenueId,
    pub(crate) executor: Executor,
    pub(crate) limits: Limits,
    pub(crate) clock: Clock,
    pub(crate) sync: SyncState,
    /// Perpetuals by symbol, learned from the product list.
    pub(crate) listings: RwLock<HashMap<String, Listing>>,
}

/// Binance USDⓈ-M futures client. Clones share one connection pool.
#[derive(Clone)]
pub struct Usdm {
    pub(crate) inner: Arc<Inner>,
}

impl fmt::Debug for Usdm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Usdm")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl Usdm {
    /// Creates a client with its own rate limits.
    ///
    /// # Errors
    ///
    /// Fails when the TLS setup of the system cannot be used.
    pub fn new(config: Config) -> Result<Self, Error> {
        Self::with_limiter(config, Arc::new(Limiter::new()))
    }

    /// Creates a client that counts against shared rate limits. Use one
    /// limiter for all clients of the same address or account.
    ///
    /// # Errors
    ///
    /// Fails when the TLS setup of the system cannot be used.
    pub fn with_limiter(config: Config, limiter: Arc<Limiter>) -> Result<Self, Error> {
        let venue = config.environment.venue_id();
        let route = config
            .http
            .local_ip
            .map_or_else(|| "default".into(), |ip| ip.to_string());
        let account = config
            .credentials
            .as_ref()
            .map_or("", |credentials| &credentials.account);
        let limits = Limits {
            weight: format!("{venue}:weight:{route}").into(),
            snapshots: format!("{venue}:snapshots:{route}").into(),
            orders_10s: format!("{venue}:orders-10s:{account}").into(),
            orders_1m: format!("{venue}:orders-1m:{account}").into(),
        };
        let executor = Executor::new(Http::new(config.http.clone())?, limiter);
        let client = Self {
            inner: Arc::new(Inner {
                config,
                venue,
                executor,
                limits,
                clock: Clock::new(),
                sync: SyncState::default(),
                listings: RwLock::default(),
            }),
        };
        client.set_weight_limit(2400);
        client.set_order_limit_10s(300);
        client.set_order_limit_1m(1200);
        Ok(client)
    }

    pub(crate) fn set_weight_limit(&self, limit: u32) {
        // Cancellations and order lookups must get through a burst of queries.
        let limits = &self.inner.limits;
        self.set_limit(&limits.weight, limit, MINUTE, limit / 10);
        self.set_limit(&limits.snapshots, limit / 4 * 3, MINUTE, 0);
    }

    pub(crate) fn set_order_limit_10s(&self, limit: u32) {
        self.set_limit(&self.inner.limits.orders_10s, limit, TEN_SECONDS, 0);
    }

    pub(crate) fn set_order_limit_1m(&self, limit: u32) {
        self.set_limit(&self.inner.limits.orders_1m, limit, MINUTE, 0);
    }

    fn set_limit(&self, key: &Arc<str>, limit: u32, window: Duration, reserve: u32) {
        let rule = Rule {
            limit,
            window,
            reserve,
        };
        self.inner.executor.limiter().set_rule(key.clone(), rule);
    }

    /// Returns the estimated venue time.
    pub(crate) fn now(&self) -> Timestamp {
        self.inner.clock.now()
    }

    pub(crate) fn weight(&self, units: u32) -> Charge {
        Charge::new(self.inner.limits.weight.clone(), units)
    }

    /// Returns the symbol, or refuses instruments of other venues.
    pub(crate) fn symbol<'a>(&self, id: &'a InstrumentId) -> Result<&'a str, Error> {
        if id.venue == self.inner.venue {
            return Ok(&id.code);
        }
        let message = format!("{id} does not belong to {}", self.inner.venue);
        Err(Error::new(ErrorKind::Validation, message))
    }

    /// Fetches public data.
    pub(crate) async fn get(&self, path: &str, query: Query, weight: u32) -> Result<Bytes, Error> {
        self.get_charged(path, query, &[self.weight(weight)]).await
    }

    pub(crate) async fn get_charged(
        &self,
        path: &str,
        query: Query,
        charges: &[Charge],
    ) -> Result<Bytes, Error> {
        let url = query.url(&self.inner.config.endpoints.rest, path);
        let build = || Ok(Request::get(url.clone()));
        let timeout = self.inner.config.timeout;
        let executor = &self.inner.executor;
        let response = executor
            .query(charges, Priority::Query, timeout, build)
            .await?;
        self.accept(response)
    }

    /// Adopts reported usage and turns error responses into errors.
    pub(crate) fn accept(&self, response: Response) -> Result<Bytes, Error> {
        self.observe(&response);
        if (200..300).contains(&response.status) {
            Ok(response.body)
        } else {
            Err(error::from_response(&response))
        }
    }

    pub(crate) fn observe(&self, response: &Response) {
        let limits = &self.inner.limits;
        for (key, header) in [
            (&limits.weight, "x-mbx-used-weight-1m"),
            (&limits.orders_10s, "x-mbx-order-count-10s"),
            (&limits.orders_1m, "x-mbx-order-count-1m"),
        ] {
            let used = response.header(header).and_then(|value| value.parse().ok());
            if let Some(used) = used {
                self.inner.executor.limiter().observe(key, used);
            }
        }
    }
}

impl Venue for Usdm {
    type Instrument = PerpInstrument;
    type OrderOptions = UsdmOptions;

    fn id(&self) -> VenueId {
        self.inner.venue.clone()
    }
}

/// Query string under construction.
#[derive(Clone, Default)]
pub(crate) struct Query(String);

impl Query {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub(crate) fn with(mut self, name: &str, value: impl fmt::Display) -> Self {
        if !self.0.is_empty() {
            self.0.push('&');
        }
        self.0.push_str(name);
        self.0.push('=');
        for byte in value.to_string().bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
                self.0.push(char::from(byte));
            } else {
                self.0.push_str(&format!("%{byte:02X}"));
            }
        }
        self
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn url(&self, base: &str, path: &str) -> String {
        if self.0.is_empty() {
            format!("{base}{path}")
        } else {
            format!("{base}{path}?{}", self.0)
        }
    }
}
