//! Products and public market data.

use std::sync::PoisonError;

use cex_core::{
    Candle, CandleRequest, Error, ErrorKind, InstrumentCatalog, InstrumentId, Interval, Level,
    MarketData, Money, OrderBook, PerpInstrument, Price, Qty, SessionState, Side, Ticker,
    Timestamp, Trade, TradingSessions,
};
use cex_runtime::Charge;
use serde::Deserialize;

use crate::client::Usdm;
use crate::error::decode;
use cex_runtime::Query;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExchangeInfo {
    rate_limits: Vec<RateLimit>,
    symbols: Vec<Symbol>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RateLimit {
    rate_limit_type: String,
    interval: String,
    interval_num: u32,
    limit: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Symbol {
    symbol: String,
    contract_type: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    margin_asset: String,
    filters: Vec<Filter>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Filter {
    filter_type: String,
    tick_size: Option<Price>,
    step_size: Option<Qty>,
    min_qty: Option<Qty>,
    notional: Option<Money>,
}

#[derive(Deserialize)]
struct TickerWire {
    price: Price,
    time: Option<i64>,
}

#[derive(Deserialize)]
pub(crate) struct LevelWire(Price, Qty);

impl From<LevelWire> for Level {
    fn from(LevelWire(price, qty): LevelWire) -> Self {
        Self { price, qty }
    }
}

#[derive(Deserialize)]
pub(crate) struct Depth {
    #[serde(rename = "lastUpdateId")]
    pub(crate) last_update_id: i64,
    #[serde(rename = "T")]
    pub(crate) time: Option<i64>,
    pub(crate) bids: Vec<LevelWire>,
    pub(crate) asks: Vec<LevelWire>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TradeWire {
    id: i64,
    price: Price,
    qty: Qty,
    time: i64,
    is_buyer_maker: bool,
}

#[derive(Deserialize)]
struct CandleWire(
    i64,
    Price,
    Price,
    Price,
    Price,
    Qty,
    serde::de::IgnoredAny,
    serde::de::IgnoredAny,
    serde::de::IgnoredAny,
    serde::de::IgnoredAny,
    serde::de::IgnoredAny,
    serde::de::IgnoredAny,
);

/// What is remembered about a perpetual.
#[derive(Clone)]
pub(crate) struct Listing {
    settle: String,
    trading: bool,
}

impl Symbol {
    fn is_perpetual(&self) -> bool {
        matches!(
            self.contract_type.as_str(),
            "PERPETUAL" | "TRADIFI_PERPETUAL"
        )
    }

    fn is_trading(&self) -> bool {
        self.status == "TRADING"
    }
}

impl Usdm {
    async fn exchange_info(&self) -> Result<Vec<Symbol>, Error> {
        let body = self.get("/fapi/v1/exchangeInfo", Query::new(), 1).await?;
        let info: ExchangeInfo = decode(&body)?;
        for rule in &info.rate_limits {
            let kind = rule.rate_limit_type.as_str();
            match (kind, rule.interval.as_str(), rule.interval_num) {
                ("REQUEST_WEIGHT", "MINUTE", 1) => self.set_weight_limit(rule.limit),
                ("ORDERS", "SECOND", 10) => self.set_order_limit_10s(rule.limit),
                ("ORDERS", "MINUTE", 1) => self.set_order_limit_1m(rule.limit),
                _ => {}
            }
        }
        let mut symbols = info.symbols;
        symbols.retain(Symbol::is_perpetual);
        let listing = |symbol: &Symbol| Listing {
            settle: symbol.margin_asset.clone(),
            trading: symbol.is_trading(),
        };
        let listings = symbols
            .iter()
            .map(|symbol| (symbol.symbol.clone(), listing(symbol)))
            .collect();
        *self
            .inner
            .listings
            .write()
            .unwrap_or_else(PoisonError::into_inner) = listings;
        Ok(symbols)
    }

    /// Fetches an order book. The weight depends on the limit.
    pub(crate) async fn depth(
        &self,
        symbol: &str,
        limit: u32,
        charges: &[Charge],
    ) -> Result<Depth, Error> {
        let query = Query::new().with("symbol", symbol).with("limit", limit);
        decode(&self.get_charged("/fapi/v1/depth", query, charges).await?)
    }

    /// Returns the asset that margin for a symbol is paid in.
    pub(crate) async fn settlement_asset(&self, symbol: &str) -> Result<String, Error> {
        let listing = match self.listing(symbol) {
            Some(listing) => listing,
            None => self.refreshed_listing(symbol).await?,
        };
        Ok(listing.settle)
    }

    /// Fails unless a symbol is listed and trades.
    pub(crate) async fn require_trading(&self, symbol: &str) -> Result<(), Error> {
        let known = self.listing(symbol).is_some_and(|listing| listing.trading);
        if known || self.refreshed_listing(symbol).await?.trading {
            return Ok(());
        }
        let message = format!("{symbol} does not trade at the moment");
        Err(Error::new(ErrorKind::Unavailable, message))
    }

    async fn refreshed_listing(&self, symbol: &str) -> Result<Listing, Error> {
        self.exchange_info().await?;
        self.listing(symbol).ok_or_else(|| not_listed(symbol))
    }

    fn listing(&self, symbol: &str) -> Option<Listing> {
        let listings = self.inner.listings.read();
        let listings = listings.unwrap_or_else(PoisonError::into_inner);
        listings.get(symbol).cloned()
    }

    /// Returns `None` when the venue published no usable order rules.
    fn perpetual(&self, symbol: Symbol, now: Timestamp) -> Option<PerpInstrument> {
        let filter = |kind: &str| symbol.filters.iter().find(|f| f.filter_type == kind);
        let lot = filter("LOT_SIZE")?;
        let tick = filter("PRICE_FILTER")?.tick_size?;
        let step = lot.step_size?;
        if tick <= Price::ZERO || step <= Qty::ZERO {
            return None;
        }
        Some(PerpInstrument {
            tick,
            step,
            min_qty: lot.min_qty?,
            min_notional: filter("MIN_NOTIONAL").and_then(|filter| filter.notional),
            id: InstrumentId::new(self.inner.venue.clone(), symbol.symbol),
            base: symbol.base_asset,
            quote: symbol.quote_asset,
            settle: symbol.margin_asset,
            updated_at: now,
        })
    }
}

fn not_listed(code: &str) -> Error {
    let message = format!("{code} is not a tradable perpetual");
    Error::new(ErrorKind::NotFound, message)
}

impl InstrumentCatalog for Usdm {
    async fn instruments(&self) -> Result<Vec<PerpInstrument>, Error> {
        let symbols = self.exchange_info().await?;
        let now = self.now();
        let mut instruments = Vec::with_capacity(symbols.len());
        for symbol in symbols.into_iter().filter(Symbol::is_trading) {
            let code = symbol.symbol.clone();
            match self.perpetual(symbol, now) {
                Some(instrument) => instruments.push(instrument),
                None => tracing::warn!(code, "skipped an instrument without usable order rules"),
            }
        }
        Ok(instruments)
    }

    async fn instrument(&self, code: &str) -> Result<PerpInstrument, Error> {
        let symbols = self.exchange_info().await?;
        symbols
            .into_iter()
            .find(|symbol| symbol.symbol == code && symbol.is_trading())
            .and_then(|symbol| self.perpetual(symbol, self.now()))
            .ok_or_else(|| not_listed(code))
    }
}

impl TradingSessions for Usdm {
    async fn session(&self, id: &InstrumentId) -> Result<SessionState, Error> {
        let code = self.symbol(id)?;
        let symbols = self.exchange_info().await?;
        let symbol = symbols
            .iter()
            .find(|symbol| symbol.symbol == code)
            .ok_or_else(|| not_listed(code))?;
        Ok(match symbol.status.as_str() {
            "TRADING" => SessionState::Open,
            "PENDING_TRADING" | "PRE_SETTLE" | "SETTLING" | "CLOSE" => {
                SessionState::Closed { next_open: None }
            }
            _ => SessionState::Unknown,
        })
    }
}

impl MarketData for Usdm {
    async fn ticker(&self, id: &InstrumentId) -> Result<Ticker, Error> {
        let query = Query::new().with("symbol", self.symbol(id)?);
        let body = self.get("/fapi/v2/ticker/price", query, 1).await?;
        let ticker: TickerWire = decode(&body)?;
        Ok(Ticker {
            instrument: id.clone(),
            last: ticker.price,
            time: ticker.time.map(Timestamp),
        })
    }

    async fn order_book(&self, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        require_positive(depth)?;
        let (limit, weight) = match depth {
            0..=5 => (5, 2),
            6..=10 => (10, 2),
            11..=20 => (20, 2),
            21..=50 => (50, 2),
            51..=100 => (100, 5),
            101..=500 => (500, 10),
            _ => (1000, 20),
        };
        let charges = [self.weight(weight)];
        let book = self.depth(self.symbol(id)?, limit, &charges).await?;
        let top = |levels: Vec<LevelWire>| levels.into_iter().take(depth).map(Level::from);
        Ok(OrderBook {
            instrument: id.clone(),
            bids: top(book.bids).collect(),
            asks: top(book.asks).collect(),
            time: book.time.map(Timestamp),
        })
    }

    async fn recent_trades(&self, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        require_positive(limit)?;
        let query = Query::new()
            .with("symbol", self.symbol(id)?)
            .with("limit", limit.min(1000));
        let body = self.get("/fapi/v1/trades", query, 5).await?;
        let trades: Vec<TradeWire> = decode(&body)?;
        let newest_first = trades.into_iter().rev().map(|trade| Trade {
            instrument: id.clone(),
            id: Some(trade.id.to_string()),
            price: trade.price,
            qty: trade.qty,
            taker: Some(taker(trade.is_buyer_maker)),
            time: Timestamp(trade.time),
        });
        Ok(newest_first.collect())
    }

    async fn candles(
        &self,
        id: &InstrumentId,
        request: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        require_positive(request.limit)?;
        let interval = match request.interval {
            Interval::M1 => "1m",
            Interval::M3 => "3m",
            Interval::M5 => "5m",
            Interval::M15 => "15m",
            Interval::M30 => "30m",
            Interval::H1 => "1h",
            Interval::H4 => "4h",
            Interval::D1 => "1d",
            Interval::W1 => "1w",
            _ => return Err(Error::unsupported("this candle length is not available")),
        };
        let limit = request.limit.min(1500);
        let weight = match limit {
            0..100 => 1,
            100..500 => 2,
            500..=1000 => 5,
            _ => 10,
        };
        let mut query = Query::new()
            .with("symbol", self.symbol(id)?)
            .with("interval", interval)
            .with("limit", limit);
        if let Some(before) = request.before {
            query = query.with("endTime", before.0.saturating_sub(1));
        }
        let body = self.get("/fapi/v1/klines", query, weight).await?;
        let candles: Vec<CandleWire> = decode(&body)?;
        let candle = |c: CandleWire| Candle {
            start: Timestamp(c.0),
            open: c.1,
            high: c.2,
            low: c.3,
            close: c.4,
            volume: c.5,
        };
        Ok(candles.into_iter().map(candle).collect())
    }
}

/// Side of the order that took liquidity.
pub(crate) fn taker(buyer_is_maker: bool) -> Side {
    if buyer_is_maker {
        Side::Sell
    } else {
        Side::Buy
    }
}

fn require_positive(count: usize) -> Result<(), Error> {
    if count == 0 {
        let message = "at least one entry must be requested";
        return Err(Error::new(ErrorKind::Validation, message));
    }
    Ok(())
}
