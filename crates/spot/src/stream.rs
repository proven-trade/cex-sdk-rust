//! Subscription tracking for streams of complete snapshots and public trades.
//! Never apply a partial book update as if it were a full snapshot.
use crate::{Client, Exchange, Transport, normalize_book, wire::invalid};
use cex_core::*;
use cex_runtime::ws::{self, Outbox, Subscribed, WsHandler, WsMessage, WsTarget};
use serde_json::Value;
use std::{collections::HashSet, marker::PhantomData, sync::Arc, time::Duration};

/// A market that sends full snapshots on its public socket.
pub trait Streaming: Exchange {
    /// Production WebSocket address.
    const WS: &'static str;
    /// Application ping in addition to the transport's WebSocket pings.
    const PING: Option<&'static str> = None;
    /// Resolves exchange aliases, preserving order.
    fn symbols(
        _t: &Transport,
        ids: &[InstrumentId],
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send {
        async move { Ok(ids.iter().map(|id| id.code.clone()).collect()) }
    }
    /// New subscription messages on each connection.
    fn subscribe(
        symbols: &[String],
        channels: &[MarketChannel],
        now: Timestamp,
    ) -> Result<Vec<Value>, Error>;
    /// Parse a JSON event or acknowledgement.
    fn message(feed: &mut Feed, value: &Value) -> Result<(), Error>;
    /// Accept binary JSON by default. Some exchanges compress messages.
    fn binary(feed: &mut Feed, bytes: &[u8]) -> Result<(), Error> {
        Self::message(feed, &serde_json::from_slice(bytes).map_err(|_| invalid())?)
    }
}

/// Rejects an invalid subscription without endlessly reconnecting.
pub fn refused() -> Error {
    Error::new(ErrorKind::Validation, "spot subscription refused")
}

/// Per-connection subscription state. A confirmation can be an explicit
/// acknowledgement or the first snapshot for that instrument and channel.
pub struct Feed {
    symbols: Vec<String>,
    ids: Vec<InstrumentId>,
    channels: Vec<MarketChannel>,
    waiting: HashSet<(usize, MarketChannel)>,
    events: Vec<MarketEvent>,
    replies: Vec<String>,
}

impl Feed {
    /// Original catalog ID for an exact wire symbol.
    pub fn id(&self, code: &str) -> Result<InstrumentId, Error> {
        self.symbols
            .iter()
            .position(|s| s == code)
            .map(|i| self.ids[i].clone())
            .ok_or_else(invalid)
    }
    /// Records an acknowledgement for one topic.
    pub fn confirm(&mut self, id: &InstrumentId, c: MarketChannel) -> Result<(), Error> {
        let i = self.ids.iter().position(|v| v == id).ok_or_else(invalid)?;
        if !self.channels.contains(&c) {
            return Err(invalid());
        }
        self.waiting.remove(&(i, c));
        Ok(())
    }
    /// Confirms a numbered request sent in symbol then channel order.
    pub fn confirm_request(&mut self, one_based: usize) -> Result<(), Error> {
        let n = one_based.checked_sub(1).ok_or_else(invalid)?;
        let i = n / self.channels.len();
        if i >= self.ids.len() {
            return Err(invalid());
        }
        self.waiting
            .remove(&(i, self.channels[n % self.channels.len()]));
        Ok(())
    }
    /// Confirms a request covering all instruments in one channel.
    pub fn confirm_channel(&mut self, one_based: usize) -> Result<(), Error> {
        let i = one_based.checked_sub(1).ok_or_else(invalid)?;
        let channel = self.channels.get(i).ok_or_else(invalid)?;
        self.waiting.retain(|(_, c)| c != channel);
        Ok(())
    }
    /// A single acknowledgement for the complete request.
    pub fn confirm_all(&mut self) {
        self.waiting.clear();
    }
    /// Queues a validated snapshot with the best levels first.
    pub fn book(&mut self, mut book: OrderBook) -> Result<(), Error> {
        normalize_book(&mut book)?;
        self.confirm(&book.instrument, MarketChannel::Book)?;
        self.events.push(MarketEvent::Book(book));
        Ok(())
    }
    /// Queues one public trade with the exact venue trade ID.
    pub fn trade(&mut self, trade: Trade) -> Result<(), Error> {
        if trade.qty <= Qty::ZERO || trade.price <= Price::ZERO || trade.time.0 <= 0 {
            return Err(invalid());
        }
        self.confirm(&trade.instrument, MarketChannel::Trades)?;
        self.events.push(MarketEvent::Trade(trade));
        Ok(())
    }
    /// Responds to a server heartbeat.
    pub fn reply(&mut self, value: Value) {
        self.replies.push(value.to_string());
    }
    fn reset(&mut self) {
        self.events.clear();
        self.replies.clear();
        self.waiting.clear();
        for i in 0..self.ids.len() {
            for &c in &self.channels {
                self.waiting.insert((i, c));
            }
        }
    }
}

type Out = Outbox<MarketEvent, ()>;
struct Handler<E> {
    transport: Arc<Transport>,
    feed: Feed,
    messages: Vec<Value>,
    interrupted: bool,
    exchange: PhantomData<E>,
}

fn ping_later(out: &mut Out) {
    out.run(Box::pin(tokio::time::sleep(Duration::from_secs(15))));
}

impl<E: Streaming> WsHandler for Handler<E> {
    type Event = MarketEvent;
    type Command = ();
    async fn target(&mut self) -> Result<WsTarget, Error> {
        self.messages = E::subscribe(
            &self.feed.symbols,
            &self.feed.channels,
            self.transport.now(),
        )?;
        if self.messages.is_empty() {
            return Err(refused());
        }
        Ok(WsTarget::new(self.transport.ws.as_deref().unwrap_or(E::WS)))
    }
    fn on_open(&mut self, out: &mut Out) -> Subscribed {
        self.feed.reset();
        for frame in self.messages.drain(..) {
            out.send_text(frame.to_string());
        }
        if E::PING.is_some() {
            ping_later(out);
        }
        Subscribed::Later
    }
    fn on_message(&mut self, message: WsMessage<'_>, out: &mut Out) -> Result<(), Error> {
        let result = match message {
            WsMessage::Text("pong") if E::PING == Some("ping") => return Ok(()),
            WsMessage::Text(s) => serde_json::from_str(s)
                .map_err(|_| invalid())
                .and_then(|v| E::message(&mut self.feed, &v)),
            WsMessage::Binary(b) => E::binary(&mut self.feed, b),
        };
        if let Err(e) = result {
            if e.kind == ErrorKind::Decode {
                out.emit(MarketEvent::Gap {
                    reason: GapReason::Undecodable,
                    instrument: None,
                });
            }
            return Err(e);
        }
        for reply in self.feed.replies.drain(..) {
            out.send_text(reply);
        }
        if self.feed.waiting.is_empty() {
            out.subscribed();
            // ws::open reports Reconnected in its next flush. Keep the new
            // snapshots behind that boundary so consumers can reset first.
            if !self.interrupted {
                for event in self.feed.events.drain(..) {
                    out.emit(event);
                }
            }
        } else if self.feed.events.len() > self.transport.socket.buffer {
            return Err(Error::new(
                ErrorKind::Unavailable,
                "waiting for missing spot subscriptions",
            ));
        }
        Ok(())
    }
    fn on_command(&mut self, (): (), out: &mut Out) {
        if let Some(ping) = E::PING {
            out.send_text(ping);
            ping_later(out);
        }
    }
    fn on_gap(&mut self, reason: GapReason, out: &mut Out) {
        out.emit(MarketEvent::Gap {
            reason,
            instrument: None,
        });
        match reason {
            GapReason::Disconnected => self.interrupted = true,
            GapReason::Reconnected => {
                self.interrupted = false;
                for event in self.feed.events.drain(..) {
                    out.emit(event);
                }
            }
            _ => (),
        }
    }
}

impl<E: Streaming, P> MarketStream for Client<E, P> {
    async fn market_events(
        &self,
        ids: &[InstrumentId],
        channels: &[MarketChannel],
    ) -> Result<EventStream<MarketEvent>, Error> {
        if ids.is_empty()
            || channels.is_empty()
            || ids.iter().collect::<HashSet<_>>().len() != ids.len()
            || channels.iter().collect::<HashSet<_>>().len() != channels.len()
        {
            return Err(refused());
        }
        for id in ids {
            self.validate(id, 1)?;
        }
        let symbols = E::symbols(&self.inner, ids).await?;
        if symbols.len() != ids.len() || symbols.iter().collect::<HashSet<_>>().len() != ids.len() {
            return Err(refused());
        }
        let feed = Feed {
            symbols,
            ids: ids.to_vec(),
            channels: channels.to_vec(),
            waiting: HashSet::new(),
            events: vec![],
            replies: vec![],
        };
        let handler = Handler::<E> {
            transport: self.inner.clone(),
            feed,
            messages: vec![],
            interrupted: false,
            exchange: PhantomData,
        };
        let (_, events) = ws::open(handler, self.inner.socket.clone(), self.inner.timeout).await?;
        Ok(events)
    }
}

/// Chooses the exchange's channel name for this public subscription.
pub fn topic(
    c: MarketChannel,
    book: &'static str,
    trades: &'static str,
) -> Result<&'static str, Error> {
    match c {
        MarketChannel::Book => Ok(book),
        MarketChannel::Trades => Ok(trades),
        _ => Err(refused()),
    }
}

/// Decodes only the best bid and offer when the feed publishes BBO snapshots.
pub fn best(
    id: InstrumentId,
    bid: &Value,
    bid_qty: &Value,
    ask: &Value,
    ask_qty: &Value,
    time: Timestamp,
) -> Result<OrderBook, Error> {
    use crate::wire::num;
    Ok(OrderBook {
        instrument: id,
        bids: vec![Level {
            price: num(bid)?,
            qty: num(bid_qty)?,
        }],
        asks: vec![Level {
            price: num(ask)?,
            qty: num(ask_qty)?,
        }],
        time: Some(time),
    })
}
