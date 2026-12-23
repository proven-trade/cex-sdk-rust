//! Order book and trade streams.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::task::{Poll, ready};
use std::time::Duration;

use cex_book::Book;
use cex_core::{
    Error, ErrorKind, EventStream, GapReason, InstrumentId, MarketChannel, MarketEvent,
    MarketStream, OrderBook, Price, Qty, Side, Timestamp, Trade,
};
use cex_runtime::ws::{Outbox, Subscribed, WsConfig, WsHandler, WsMessage, WsTarget};
use cex_runtime::{Charge, ws};
use futures_util::StreamExt;
use futures_util::stream::{poll_fn, select};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::time::sleep;

use crate::client::Usdm;
use crate::error::decode;
use crate::market::{Depth, LevelWire, taker};

/// Levels per side of the books that consumers receive.
const LEVELS: usize = 20;
/// Most instruments per call. All of them have to fit into one URL.
const MAX_INSTRUMENTS: usize = 200;
/// Updates kept per instrument while its snapshot is loading.
const MAX_WAITING: usize = 1_000;
const MIN_RETRY: Duration = Duration::from_millis(250);
const MAX_RETRY: Duration = Duration::from_secs(30);

impl MarketStream for Usdm {
    /// Books contain the best 20 levels per side and arrive up to ten times per
    /// second. Trades combine what one order traded at one price, and carry
    /// the identifier of the last trade combined.
    ///
    /// # Errors
    ///
    /// Refuses more than 200 instruments and those that do not trade now.
    async fn market_events(
        &self,
        ids: &[InstrumentId],
        channels: &[MarketChannel],
    ) -> Result<EventStream<MarketEvent>, Error> {
        let invalid = |message: &str| Err(Error::new(ErrorKind::Validation, message));
        let mut symbols: Vec<&str> = Vec::new();
        for id in ids {
            let symbol = self.symbol(id)?;
            if !symbols.contains(&symbol) {
                // Binance accepts unknown names and then stays silent.
                self.require_trading(symbol).await?;
                symbols.push(symbol);
            }
        }
        if symbols.is_empty() || channels.is_empty() {
            return invalid("at least one instrument and one channel must be requested");
        }
        if symbols.len() > MAX_INSTRUMENTS {
            return invalid("at most 200 instruments fit into one stream");
        }
        let (mut books, mut trades) = (false, false);
        for channel in channels {
            match channel {
                MarketChannel::Book => books = true,
                MarketChannel::Trades => trades = true,
                _ => return Err(Error::unsupported("this channel is not available")),
            }
        }
        match (books, trades) {
            (true, true) => {
                let both = tokio::try_join!(self.books(&symbols), self.trades(&symbols));
                both.map(|(books, trades)| merge(books, trades))
            }
            (true, false) => self.books(&symbols).await,
            _ => self.trades(&symbols).await,
        }
    }
}

impl Usdm {
    async fn books(&self, symbols: &[&str]) -> Result<EventStream<MarketEvent>, Error> {
        let base = &self.inner.config.endpoints.public_ws;
        let handler = BookHandler {
            url: stream_url(base, symbols, "depth@100ms"),
            books: self.per_symbol(symbols),
            client: self.clone(),
        };
        self.open(handler, self.ws_config()).await
    }

    async fn trades(&self, symbols: &[&str]) -> Result<EventStream<MarketEvent>, Error> {
        let base = &self.inner.config.endpoints.market_ws;
        let handler = TradeHandler {
            url: stream_url(base, symbols, "aggTrade"),
            instruments: self.per_symbol(symbols),
        };
        self.open(handler, self.ws_config()).await
    }

    pub(crate) async fn open<H: WsHandler>(
        &self,
        handler: H,
        config: WsConfig,
    ) -> Result<EventStream<H::Event>, Error> {
        let limit = self.inner.config.timeout;
        Ok(ws::open(handler, config, limit).await?.1)
    }

    fn per_symbol<T: From<InstrumentId>>(&self, symbols: &[&str]) -> HashMap<Arc<str>, T> {
        let entry = |symbol: &&str| {
            let id = InstrumentId::new(self.inner.venue.clone(), *symbol);
            (Arc::from(*symbol), T::from(id))
        };
        symbols.iter().map(entry).collect()
    }

    pub(crate) fn ws_config(&self) -> WsConfig {
        let http = &self.inner.config.http;
        WsConfig {
            local_ip: http.local_ip,
            connect_timeout: http.connect_timeout,
            ..WsConfig::default()
        }
    }
}

/// Combines two streams. An error of either one ends the result.
///
/// The result counts as connected only while both streams are.
fn merge(a: EventStream<MarketEvent>, b: EventStream<MarketEvent>) -> EventStream<MarketEvent> {
    let mut both = Some(select(a.map(|item| (0, item)), b.map(|item| (1, item))));
    let mut down = [false; 2];
    let mut repeat = false;
    let disconnected = || gap(GapReason::Disconnected, None);
    Box::pin(poll_fn(move |context| {
        loop {
            if std::mem::take(&mut repeat) {
                return Poll::Ready(Some(Ok(disconnected())));
            }
            let Some(streams) = &mut both else {
                return Poll::Ready(None);
            };
            let (side, event) = match ready!(streams.poll_next_unpin(context)) {
                Some((side, Ok(event))) => (side, event),
                other => {
                    both = None;
                    return Poll::Ready(other.map(|(_, item)| item));
                }
            };
            if let MarketEvent::Gap { reason, .. } = &event {
                let were_down = down.contains(&true);
                match reason {
                    GapReason::Disconnected => {
                        down[side] = true;
                        if were_down {
                            continue;
                        }
                    }
                    GapReason::Reconnected => {
                        down[side] = false;
                        if down.contains(&true) {
                            continue;
                        }
                    }
                    // This side is connected, unless it says otherwise next.
                    GapReason::Lagged => {
                        down[side] = false;
                        repeat = down.contains(&true);
                    }
                    _ => {}
                }
            }
            return Poll::Ready(Some(Ok(event)));
        }
    }))
}

fn stream_url(base: &str, symbols: &[&str], channel: &str) -> String {
    let mut url = format!("{base}?streams=");
    for (index, symbol) in symbols.iter().enumerate() {
        if index > 0 {
            url.push('/');
        }
        for byte in symbol.to_ascii_lowercase().bytes() {
            if byte.is_ascii_alphanumeric() || byte == b'_' {
                url.push(char::from(byte));
            } else {
                url.push_str(&format!("%{byte:02X}"));
            }
        }
        url.push('@');
        url.push_str(channel);
    }
    url
}

#[derive(Deserialize)]
struct Envelope<T> {
    data: T,
}

pub(crate) fn read<T: DeserializeOwned>(message: WsMessage<'_>) -> Result<T, Error> {
    match message {
        WsMessage::Text(text) => decode(text.as_bytes()),
        WsMessage::Binary(bytes) => decode(bytes),
    }
}

/// Reads a message, or reports it to the consumer.
fn read_or_report<T: DeserializeOwned, C>(
    message: WsMessage<'_>,
    out: &mut Outbox<MarketEvent, C>,
) -> Option<T> {
    match read::<Envelope<T>>(message) {
        Ok(envelope) => Some(envelope.data),
        Err(error) => {
            tracing::warn!(%error, "skipped a market data message");
            out.emit(gap(GapReason::Undecodable, None));
            None
        }
    }
}

fn gap(reason: GapReason, instrument: Option<InstrumentId>) -> MarketEvent {
    MarketEvent::Gap { reason, instrument }
}

#[derive(Deserialize)]
struct TradeWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "a")]
    id: i64,
    #[serde(rename = "l")]
    last_trade: i64,
    #[serde(rename = "p")]
    price: Price,
    #[serde(rename = "q")]
    qty: Qty,
    #[serde(rename = "T")]
    time: i64,
    #[serde(rename = "m")]
    buyer_is_maker: bool,
}

struct TradeState {
    instrument: InstrumentId,
    /// Identifiers have no gaps, so this shows whether something is missing.
    last: Option<i64>,
}

impl From<InstrumentId> for TradeState {
    fn from(instrument: InstrumentId) -> Self {
        Self {
            instrument,
            last: None,
        }
    }
}

struct TradeHandler {
    url: String,
    instruments: HashMap<Arc<str>, TradeState>,
}

impl WsHandler for TradeHandler {
    type Event = MarketEvent;
    type Command = std::convert::Infallible;

    async fn target(&mut self) -> Result<WsTarget, Error> {
        Ok(WsTarget::new(self.url.clone()))
    }

    fn on_open(&mut self, _: &mut Outbox<MarketEvent, Self::Command>) -> Subscribed {
        for state in self.instruments.values_mut() {
            state.last = None;
        }
        Subscribed::Now
    }

    fn on_message(
        &mut self,
        message: WsMessage<'_>,
        out: &mut Outbox<MarketEvent, Self::Command>,
    ) -> Result<(), Error> {
        let Some(trade) = read_or_report::<TradeWire, _>(message, out) else {
            return Ok(());
        };
        let Some(state) = self.instruments.get_mut(trade.symbol.as_str()) else {
            return Ok(());
        };
        if state.last.is_some_and(|last| trade.id <= last) {
            return Ok(());
        }
        if state.last.is_some_and(|last| trade.id != last + 1) {
            out.emit(gap(GapReason::Sequence, Some(state.instrument.clone())));
        }
        state.last = Some(trade.id);
        out.emit(MarketEvent::Trade(Trade {
            instrument: state.instrument.clone(),
            id: Some(trade.last_trade.to_string()),
            price: trade.price,
            qty: trade.qty,
            taker: Some(taker(trade.buyer_is_maker)),
            time: Timestamp(trade.time),
        }));
        Ok(())
    }

    fn on_command(&mut self, command: Self::Command, _: &mut Outbox<MarketEvent, Self::Command>) {
        match command {}
    }

    fn on_gap(&mut self, reason: GapReason, out: &mut Outbox<MarketEvent, Self::Command>) {
        out.emit(gap(reason, None));
    }
}

#[derive(Deserialize)]
struct Update {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "T")]
    time: i64,
    /// Identifier of the last change in this update.
    #[serde(rename = "u")]
    last: i64,
    /// The same of the update before. Identifiers are shared by all
    /// instruments, so only this shows whether something is missing.
    #[serde(rename = "pu")]
    previous: i64,
    #[serde(rename = "b")]
    bids: Vec<LevelWire>,
    #[serde(rename = "a")]
    asks: Vec<LevelWire>,
}

#[derive(Clone, Copy)]
enum Phase {
    /// Waiting for a snapshot.
    Loading,
    /// Showing a snapshot that no update has followed yet.
    Loaded { last: i64 },
    /// Following the updates.
    Live { last: i64 },
}

struct BookState {
    instrument: InstrumentId,
    phase: Phase,
    book: Book,
    time: Option<Timestamp>,
    waiting: VecDeque<Update>,
    /// Snapshots requested since the book was last live.
    attempts: u32,
    /// Whether the consumer relies on a book that no gap has invalidated.
    shown: bool,
}

impl From<InstrumentId> for BookState {
    fn from(instrument: InstrumentId) -> Self {
        Self {
            instrument,
            phase: Phase::Loading,
            book: Book::new(),
            time: None,
            waiting: VecDeque::new(),
            attempts: 0,
            shown: false,
        }
    }
}

/// What to do after an update.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    /// The book did not change.
    Nothing,
    Changed,
    /// The snapshot is older than the first update received.
    Outdated,
    /// An update is missing.
    Skipped,
}

impl BookState {
    fn update(&mut self, update: Update) -> Step {
        let failure = match self.phase {
            Phase::Loading => {
                if self.waiting.len() == MAX_WAITING {
                    self.waiting.pop_front();
                }
                self.waiting.push_back(update);
                return Step::Nothing;
            }
            Phase::Loaded { last } if update.last <= last => return Step::Nothing,
            Phase::Loaded { last } if update.previous <= last => None,
            Phase::Loaded { .. } => Some(Step::Outdated),
            Phase::Live { last } if update.previous == last => None,
            Phase::Live { .. } => Some(Step::Skipped),
        };
        if let Some(failure) = failure {
            self.phase = Phase::Loading;
            self.waiting.push_back(update);
            return failure;
        }
        self.phase = Phase::Live { last: update.last };
        self.attempts = 0;
        self.time = Some(Timestamp(update.time));
        for level in update.bids {
            self.book.apply(Side::Buy, level.into());
        }
        for level in update.asks {
            self.book.apply(Side::Sell, level.into());
        }
        Step::Changed
    }

    /// Adopts a snapshot and the updates that arrived in the meantime.
    fn load(&mut self, snapshot: Depth) -> Step {
        self.book.reset(
            snapshot.bids.into_iter().map(Into::into),
            snapshot.asks.into_iter().map(Into::into),
        );
        self.time = snapshot.time.map(Timestamp);
        self.phase = Phase::Loaded {
            last: snapshot.last_update_id,
        };
        let mut result = Step::Changed;
        for update in std::mem::take(&mut self.waiting) {
            let step = self.update(update);
            if matches!(step, Step::Outdated | Step::Skipped) {
                result = step;
            }
        }
        result
    }

    /// Forgets everything that depends on the connection.
    fn restart(&mut self) {
        self.phase = Phase::Loading;
        self.waiting.clear();
        self.attempts = 0;
        self.shown = false;
    }

    fn event(&mut self) -> MarketEvent {
        self.shown = true;
        let (bids, asks) = self.book.top(LEVELS);
        MarketEvent::Book(OrderBook {
            instrument: self.instrument.clone(),
            bids,
            asks,
            time: self.time,
        })
    }
}

/// A finished snapshot request.
struct Loaded {
    symbol: Arc<str>,
    result: Result<Depth, Error>,
}

type BookOutbox = Outbox<MarketEvent, Loaded>;

struct BookHandler {
    client: Usdm,
    url: String,
    books: HashMap<Arc<str>, BookState>,
}

/// Requests a snapshot, later and later while that does not lead to a live
/// book.
fn request(
    client: &Usdm,
    symbol: Arc<str>,
    state: &mut BookState,
    at_least: Duration,
    out: &mut BookOutbox,
) {
    let delay = match state.attempts {
        0 => Duration::ZERO,
        attempts => (MIN_RETRY * 2u32.pow((attempts - 1).min(10))).min(MAX_RETRY),
    };
    state.attempts += 1;
    let client = client.clone();
    out.run(async move {
        sleep(delay.max(at_least)).await;
        let snapshots = client.inner.limits.snapshots.clone();
        let charges = [client.weight(20), Charge::new(snapshots, 20)];
        let result = client.depth(&symbol, 1000, &charges).await;
        Loaded { symbol, result }
    });
}

impl BookHandler {
    fn proceed(&mut self, symbol: &str, step: Step, out: &mut BookOutbox) {
        let Some((symbol, _)) = self.books.get_key_value(symbol) else {
            return;
        };
        let symbol = symbol.clone();
        let Some(state) = self.books.get_mut(&symbol) else {
            return;
        };
        match step {
            Step::Nothing => return,
            Step::Changed => return out.emit(state.event()),
            Step::Outdated | Step::Skipped => {
                if std::mem::take(&mut state.shown) {
                    let instrument = Some(state.instrument.clone());
                    out.emit(gap(GapReason::Sequence, instrument));
                }
            }
        }
        request(&self.client, symbol, state, Duration::ZERO, out);
    }
}

impl WsHandler for BookHandler {
    type Event = MarketEvent;
    type Command = Loaded;

    async fn target(&mut self) -> Result<WsTarget, Error> {
        Ok(WsTarget::new(self.url.clone()))
    }

    fn on_open(&mut self, out: &mut BookOutbox) -> Subscribed {
        for (symbol, state) in &mut self.books {
            state.restart();
            request(&self.client, symbol.clone(), state, Duration::ZERO, out);
        }
        Subscribed::Now
    }

    fn on_message(&mut self, message: WsMessage<'_>, out: &mut BookOutbox) -> Result<(), Error> {
        let Some(mut update) = read_or_report::<Update, _>(message, out) else {
            return Ok(());
        };
        let symbol = std::mem::take(&mut update.symbol);
        if let Some(state) = self.books.get_mut(symbol.as_str()) {
            let step = state.update(update);
            self.proceed(&symbol, step, out);
        }
        Ok(())
    }

    fn on_command(&mut self, loaded: Loaded, out: &mut BookOutbox) {
        let Some(state) = self.books.get_mut(&loaded.symbol) else {
            return;
        };
        match loaded.result {
            Ok(snapshot) => {
                let step = state.load(snapshot);
                self.proceed(&loaded.symbol, step, out);
            }
            Err(error) => {
                tracing::warn!(%error, symbol = %loaded.symbol, "could not load an order book");
                let at_least = error.retry_after.unwrap_or_default().min(MAX_RETRY);
                request(&self.client, loaded.symbol, state, at_least, out);
            }
        }
    }

    fn on_gap(&mut self, reason: GapReason, out: &mut BookOutbox) {
        out.emit(gap(reason, None));
        match reason {
            GapReason::Disconnected => self.books.values_mut().for_each(BookState::restart),
            // The last book of a quiet instrument may have been discarded.
            GapReason::Lagged => {
                for state in self.books.values_mut() {
                    if !matches!(state.phase, Phase::Loading) {
                        out.emit(state.event());
                    }
                }
            }
            _ => {}
        }
    }
}
