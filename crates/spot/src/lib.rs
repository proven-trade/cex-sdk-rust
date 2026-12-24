//! Common spot market data and validation.

use cex_core::*;
use cex_runtime::{
    Charge, Clock, Executor, Http, HttpConfig, Limiter, Priority, Query, Request, Rule,
};
use serde_json::Value;
use std::{marker::PhantomData, sync::Arc, time::Duration};

mod auth;
pub use auth::Credentials;
pub mod stream;
pub mod v3;
pub mod wire;
pub mod won;

/// Transport settings. The default uses the exchange's public production API.
#[derive(Clone, Debug)]
pub struct Config {
    /// Override the REST base URL for a proxy or test server.
    pub rest: Option<String>,
    /// Optional public WebSocket endpoint override.
    pub ws: Option<String>,
    /// Local bind address, connection timeout and response size limit.
    pub http: HttpConfig,
    /// Total time allowed for a request and a possible read retry.
    pub timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            rest: None,
            ws: None,
            http: HttpConfig::default(),
            timeout: Duration::from_secs(10),
        }
    }
}

/// Wire format and resource paths for a single spot exchange.
pub trait Exchange: Send + Sync + 'static {
    /// Stable product namespace.
    const ID: &'static str;
    /// Production REST endpoint.
    const URL: &'static str;
    /// Conservative per-IP request budget per second.
    const RATE: u32 = 4;
    /// Checks application status before decoding a success payload.
    fn success(_v: &Value) -> bool {
        true
    }
    /// Lists enabled markets.
    fn catalog(t: &Transport) -> impl Future<Output = Result<Vec<SpotInstrument>, Error>> + Send;
    /// Last trade.
    fn ticker(
        t: &Transport,
        id: &InstrumentId,
    ) -> impl Future<Output = Result<Ticker, Error>> + Send;
    /// Full depth snapshot, possibly truncated.
    fn book(
        t: &Transport,
        id: &InstrumentId,
        depth: usize,
    ) -> impl Future<Output = Result<OrderBook, Error>> + Send;
    /// Latest executions.
    fn trades(
        t: &Transport,
        id: &InstrumentId,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Trade>, Error>> + Send;
    /// A page of bars.
    fn candles(
        t: &Transport,
        id: &InstrumentId,
        r: CandleRequest,
    ) -> impl Future<Output = Result<Vec<Candle>, Error>> + Send;
}

/// Spot client. Clones share the same connection pool and rate limits.
/// The optional protocol marker selects the authenticated API at compile time.
pub struct Client<E, P = ()> {
    inner: Arc<Transport>,
    auth: Option<Arc<auth::Session>>,
    exchange: PhantomData<(E, fn() -> P)>,
}
impl<E, P> Clone for Client<E, P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            auth: self.auth.clone(),
            exchange: PhantomData,
        }
    }
}

/// Public REST session used by exchange adapters.
pub struct Transport {
    executor: Executor,
    charge: Charge,
    url: String,
    timeout: Duration,
    success: fn(&Value) -> bool,
    venue: VenueId,
    clock: Clock,
    ws: Option<String>,
    socket: cex_runtime::ws::WsConfig,
}
impl Transport {
    /// Current UTC timestamp.
    pub fn now(&self) -> Timestamp {
        self.clock.now()
    }
    /// Builds a listing with no assumed trading rules.
    pub fn pair(&self, code: &str, base: &str, quote: &str) -> Result<SpotInstrument, Error> {
        if code.is_empty() || base.is_empty() || quote.is_empty() {
            return Err(wire::invalid());
        }
        Ok(SpotInstrument {
            id: InstrumentId::new(self.venue.clone(), code),
            base: base.into(),
            quote: quote.into(),
            ticks: None,
            step: None,
            min_qty: None,
            min_notional: None,
            limits: SpotLimits::default(),
            updated_at: self.now(),
        })
    }
    /// Gets one JSON response, checking transport and exchange status.
    pub async fn get(&self, path: &str, params: &[(&str, &str)]) -> Result<Value, Error> {
        let query = params.iter().fold(Query::new(), |q, (k, v)| q.with(k, v));
        let url = query.url(&self.url, path);
        let response = self
            .executor
            .query(
                std::slice::from_ref(&self.charge),
                Priority::Query,
                self.timeout,
                || Ok(Request::get(url.clone())),
            )
            .await?;
        let kind = match response.status {
            200..=299 => None,
            404 => Some(ErrorKind::NotFound),
            418 | 429 => Some(ErrorKind::RateLimited),
            500..=599 => Some(ErrorKind::Unavailable),
            _ => Some(ErrorKind::Venue),
        };
        if let Some(kind) = kind {
            return Err(Error::new(
                kind,
                format!("{} market data HTTP {}", self.venue, response.status),
            ));
        }
        let v = serde_json::from_slice(&response.body).map_err(|_| wire::invalid())?;
        if !(self.success)(&v) {
            return Err(Error::new(
                ErrorKind::Venue,
                format!("{} refused the market query", self.venue),
            ));
        }
        Ok(v)
    }
}

impl<E: Exchange, P> Client<E, P> {
    /// Connects to the public API without a key.
    pub fn new(config: Config) -> Result<Self, Error> {
        Self::with_limiter(config, Arc::new(Limiter::new()))
    }
    /// Shares an IP request budget with other clients for the same venue.
    pub fn with_limiter(config: Config, limiter: Arc<Limiter>) -> Result<Self, Error> {
        let key: Arc<str> = format!("{}:public:{:?}", E::ID, config.http.local_ip).into();
        limiter.set_rule(
            key.clone(),
            Rule {
                limit: E::RATE,
                window: Duration::from_secs(1),
                reserve: 0,
            },
        );
        let inner = Transport {
            ws: config.ws,
            socket: cex_runtime::ws::WsConfig {
                local_ip: config.http.local_ip,
                connect_timeout: config.http.connect_timeout,
                ..Default::default()
            },
            executor: Executor::new(Http::new(config.http)?, limiter),
            charge: Charge::new(key, 1),
            url: config.rest.unwrap_or_else(|| E::URL.into()),
            timeout: config.timeout,
            success: E::success,
            venue: VenueId::new(E::ID),
            clock: Clock::new(),
        };
        Ok(Self {
            inner: Arc::new(inner),
            auth: None,
            exchange: PhantomData,
        })
    }
    fn validate(&self, id: &InstrumentId, count: usize) -> Result<(), Error> {
        // Some protocols embed a code in the path. Never accept a path/query fragment.
        if id.venue != self.id()
            || count == 0
            || id.code.is_empty()
            || id.code.len() > 128
            || !id
                .code
                .chars()
                .all(|c| c.is_alphanumeric() || "-_.".contains(c))
            || matches!(id.code.as_str(), "." | "..")
        {
            return Err(Error::new(
                ErrorKind::Validation,
                "invalid spot market or zero depth/limit",
            ));
        }
        Ok(())
    }
}
impl<E: Exchange, P> Venue for Client<E, P> {
    type Instrument = SpotInstrument;
    type OrderOptions = ();
    fn id(&self) -> VenueId {
        self.inner.venue.clone()
    }
}
impl<E: Exchange, P> InstrumentCatalog for Client<E, P> {
    async fn instruments(&self) -> Result<Vec<SpotInstrument>, Error> {
        E::catalog(&self.inner).await
    }
    async fn instrument(&self, code: &str) -> Result<SpotInstrument, Error> {
        self.validate(&InstrumentId::new(self.id(), code), 1)?;
        self.instruments()
            .await?
            .into_iter()
            .find(|p| p.id.code == code)
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "unknown spot market"))
    }
}
impl<E: Exchange, P> MarketData for Client<E, P> {
    async fn ticker(&self, id: &InstrumentId) -> Result<Ticker, Error> {
        self.validate(id, 1)?;
        let result = E::ticker(&self.inner, id).await?;
        if result.last <= Price::ZERO {
            return Err(wire::invalid());
        }
        Ok(result)
    }
    async fn order_book(&self, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        self.validate(id, depth)?;
        let mut book = E::book(&self.inner, id, depth).await?;
        normalize_book(&mut book)?;
        book.bids.truncate(depth);
        book.asks.truncate(depth);
        Ok(book)
    }
    async fn recent_trades(&self, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        self.validate(id, limit)?;
        let mut rows = E::trades(&self.inner, id, limit).await?;
        if rows
            .iter()
            .any(|r| r.price <= Price::ZERO || r.qty <= Qty::ZERO)
        {
            return Err(wire::invalid());
        }
        rows.sort_by_key(|r| std::cmp::Reverse(r.time));
        rows.truncate(limit);
        Ok(rows)
    }
    async fn candles(&self, id: &InstrumentId, r: CandleRequest) -> Result<Vec<Candle>, Error> {
        self.validate(id, r.limit)?;
        if r.before.is_some_and(|b| b.0 <= 0) {
            return Err(Error::new(
                ErrorKind::Validation,
                "expected a positive candle cutoff",
            ));
        }
        let mut rows = E::candles(&self.inner, id, r).await?;
        if rows.iter().any(|bar| {
            bar.low <= Price::ZERO
                || bar.volume < Qty::ZERO
                || bar.open < bar.low
                || bar.close < bar.low
                || bar.open > bar.high
                || bar.close > bar.high
        }) {
            return Err(wire::invalid());
        }
        rows.retain(|row| r.before.is_none_or(|b| row.start < b));
        rows.sort_by_key(|row| row.start);
        rows.drain(..rows.len().saturating_sub(r.limit));
        Ok(rows)
    }
}

fn normalize_book(book: &mut OrderBook) -> Result<(), Error> {
    for levels in [&mut book.bids, &mut book.asks] {
        // Empty levels in a full snapshot carry no liquidity.
        levels.retain(|level| level.qty != Qty::ZERO);
        if levels
            .iter()
            .any(|l| l.price <= Price::ZERO || l.qty <= Qty::ZERO)
        {
            return Err(wire::invalid());
        }
    }
    book.bids.sort_by_key(|l| std::cmp::Reverse(l.price));
    book.asks.sort_by_key(|l| l.price);
    Ok(())
}
