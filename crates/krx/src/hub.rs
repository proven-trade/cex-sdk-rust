//! The one real-time connection a broker allows, shared by all streams.
//!
//! [`Connection`] opens it for the first stream, closes it after the last one,
//! restores it after interruptions and passes events on. What the messages look
//! like is up to a [`Protocol`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cex_core::{
    Error, ErrorKind, EventStream, Fill, GapReason, MarketEvent, Order, OrderEvent, OrderRef,
    OrderStatus, Qty,
};
use cex_runtime::ws::{
    self, Outbox, Subscribed, WsConfig, WsHandle, WsHandler, WsMessage, WsTarget,
};
use cex_runtime::{HttpConfig, feed};
use futures_util::StreamExt;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep, timeout_at};

use crate::time::Date;

/// Events kept for a slow consumer.
const BUFFER: usize = 1024;
/// Brokers block app keys that connect too often.
const MIN_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Longest wait for the confirmation of a topic after a reconnect.
const MAX_CONFIRMATION: Duration = Duration::from_secs(10);
/// How often to look for an order until the history has caught up with a
/// notice. The pause doubles.
const LOOKUPS: u32 = 4;
const LOOKUP_PAUSE: Duration = Duration::from_millis(500);

/// One registration at the venue.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Topic {
    /// Function, such as trades.
    pub id: &'static str,
    /// Product code or user.
    pub key: String,
}

/// Whether topics begin or end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Request {
    /// The venue is to send their events.
    Register,
    /// The venue is to stop that.
    Remove,
}

/// What a message is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
    /// Market data.
    Market,
    /// The user's orders.
    Orders,
}

/// What a [`Protocol`] has understood, or wants to do.
#[derive(Debug)]
pub enum Action {
    /// The connection accepts registrations from now on.
    Ready,
    /// A topic is active.
    Confirmed(&'static str, String),
    /// The venue refused a topic. Without a key it can be any topic of this
    /// function that is not active yet.
    Refused(&'static str, Option<String>, Error),
    /// An event of the topic with this function and key.
    Market(&'static str, String, MarketEvent),
    /// News about an order.
    Notice(Notice),
    /// A message that could not be read, and what it was about if that is
    /// known.
    Garbage(Option<Subject>),
    /// Sends a text message.
    Send(String),
    /// Sends a pong frame.
    Pong(String),
}

/// Collects actions.
pub type Actions = VecDeque<Action>;

/// The messages of a venue.
pub trait Protocol: Send + 'static {
    /// Looks up orders after a notice.
    type Client: Clone + Send + Sync + 'static;

    /// Returns the client.
    fn client(&self) -> &Self::Client;

    /// Fetches an order after a notice. This must not take precedence over the
    /// caller's own queries, since there can be many notices.
    fn look_up(
        client: &Self::Client,
        order: &OrderRef,
    ) -> impl Future<Output = Result<Order, Error>> + Send;

    /// Whether a request has waited this long for its answer and holds back
    /// others. Causes a new connection.
    fn is_stuck(&self, _patience: Duration) -> bool {
        false
    }

    /// Checks whether one connection may have so many topics.
    ///
    /// # Errors
    ///
    /// Fails when they are too many.
    fn check(topics: &HashSet<Topic>) -> Result<(), Error>;

    /// Returns where to connect. Called before every attempt.
    fn target(&mut self) -> impl Future<Output = Result<WsTarget, Error>> + Send;

    /// Starts anew after a connection was opened. Nothing is registered before
    /// [`Action::Ready`].
    fn open(&mut self, actions: &mut Actions);

    /// Registers or removes topics.
    fn request(&mut self, request: Request, topics: Vec<Topic>, actions: &mut Actions);

    /// Reads a message.
    ///
    /// # Errors
    ///
    /// An error causes a new connection, or ends all streams if its kind shows
    /// that trying again cannot help. See [`WsHandler`].
    fn read(&mut self, text: &str, actions: &mut Actions) -> Result<(), Error>;
}

/// News about orders. Only fills are taken from it as they are. Everything else
/// says which orders to look up, and what their state must show at least.
#[derive(Clone, Debug)]
pub struct Notice {
    /// Day of the orders.
    pub date: Date,
    /// What has traded.
    pub fill: Option<Fill>,
    /// Total quantity of the order that traded, if it is known.
    pub order_qty: Option<Qty>,
    /// Number of an order that is over because of this.
    pub ended: Option<String>,
    /// Orders whose state may have changed.
    pub affected: Vec<OrderRef>,
}

/// What notices have said about the orders of a day.
#[derive(Default)]
struct Known {
    date: Option<Date>,
    orders: HashMap<String, Least>,
}

impl Known {
    fn note(&mut self, notice: &Notice) {
        if self.date != Some(notice.date) {
            // Order numbers start again.
            self.date = Some(notice.date);
            self.orders.clear();
        }
        if let Some(fill) = &notice.fill {
            let number = fill.order.order_id.as_str().to_owned();
            let least = self.orders.entry(number).or_default();
            let sum = Qty::new(least.filled.get() + fill.qty.get());
            // In case the venue repeats a notice.
            least.filled = notice.order_qty.map_or(sum, |qty| sum.min(qty));
        }
        if let Some(number) = &notice.ended {
            self.orders.entry(number.clone()).or_default().ended = true;
        }
    }

    /// Forgets an order that the history does not confirm. A repeated or forged
    /// notice must not hold back its later states.
    fn forget(&mut self, number: &str) {
        self.orders.remove(number);
    }

    fn about(&self, number: &str) -> Least {
        self.orders.get(number).copied().unwrap_or_default()
    }
}

/// How far an order has come at least.
#[derive(Clone, Copy)]
struct Least {
    filled: Qty,
    ended: bool,
}

impl Default for Least {
    fn default() -> Self {
        Self {
            filled: Qty::ZERO,
            ended: false,
        }
    }
}

impl Least {
    /// Whether the history has caught up with the notices.
    fn is_met_by(self, order: &Order) -> bool {
        let open = matches!(
            order.status,
            OrderStatus::Accepted | OrderStatus::PartiallyFilled
        );
        order.filled >= self.filled && !(self.ended && open)
    }
}

/// Where the events of a stream go.
enum Sink {
    Market(feed::Sender<MarketEvent>),
    Orders(feed::Sender<OrderEvent>),
}

impl Sink {
    fn gap(&self, reason: GapReason) {
        match self {
            Self::Market(feed) => feed.gap(reason),
            Self::Orders(feed) => feed.gap(reason),
        }
    }

    fn end(&self, error: Error) {
        match self {
            Self::Market(feed) => feed.end(error),
            Self::Orders(feed) => feed.end(error),
        }
    }

    fn subject(&self) -> Subject {
        match self {
            Self::Market(_) => Subject::Market,
            Self::Orders(_) => Subject::Orders,
        }
    }
}

type Ready = oneshot::Sender<Result<(), Error>>;

struct Subscriber {
    id: u64,
    topics: Vec<Topic>,
    sink: Sink,
    /// Present until all topics are active for the first time.
    ready: Option<Ready>,
}

impl Subscriber {
    fn wants(&self, id: &str, key: &str) -> bool {
        let mut topics = self.topics.iter();
        topics.any(|topic| topic.id == id && topic.key == key)
    }

    fn fail(self, error: Error) {
        match self.ready {
            // An error means that the caller has given up.
            Some(ready) => drop(ready.send(Err(error))),
            None => self.sink.end(error),
        }
    }
}

#[derive(Default)]
struct Registry {
    subscribers: Vec<Subscriber>,
    next_id: u64,
    /// The session is over, so later streams need another one.
    closed: bool,
    /// Why there is no connection.
    trouble: Option<Error>,
}

impl Registry {
    fn topics(&self) -> HashSet<Topic> {
        let topics = self.subscribers.iter().flat_map(|one| &one.topics);
        topics.cloned().collect()
    }

    /// Streams that have been handed to the caller.
    fn active(&self) -> impl Iterator<Item = &Sink> {
        let active = self.subscribers.iter().filter(|one| one.ready.is_none());
        active.map(|one| &one.sink)
    }
}

#[derive(Default)]
struct Shared {
    registry: Mutex<Registry>,
    /// Signals that there may be no subscriber left.
    idle: Notify,
}

impl Shared {
    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Removes subscribers.
    fn take(&self, which: impl Fn(&Subscriber) -> bool) -> Vec<Subscriber> {
        let mut registry = self.registry();
        let taken = registry.subscribers.extract_if(.., |one| which(one));
        let taken = taken.collect();
        if registry.subscribers.is_empty() {
            self.idle.notify_one();
        }
        taken
    }

    fn finish(&self, error: &Error) {
        self.registry().closed = true;
        for subscriber in self.take(|_| true) {
            subscriber.fail(error.clone());
        }
    }

    fn close_if_idle(&self) -> bool {
        let mut registry = self.registry();
        registry.closed |= registry.subscribers.is_empty();
        registry.closed
    }
}

/// The running session of a client.
#[derive(Clone)]
struct Hub {
    shared: Arc<Shared>,
    handle: WsHandle<Command>,
}

/// Settings of the connection.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    local_ip: Option<std::net::IpAddr>,
    connect_timeout: Duration,
    timeout: Duration,
}

impl Settings {
    /// Uses the settings of a client. `timeout` limits how long a new stream
    /// waits for its topics.
    pub fn new(http: &HttpConfig, timeout: Duration) -> Self {
        Self {
            local_ip: http.local_ip,
            connect_timeout: http.connect_timeout,
            timeout,
        }
    }
}

impl Hub {
    fn start<P: Protocol>(protocol: P, settings: Settings) -> Self {
        let shared = Arc::new(Shared::default());
        let patience = settings.timeout.min(MAX_CONFIRMATION);
        let config = WsConfig {
            local_ip: settings.local_ip,
            connect_timeout: settings.connect_timeout,
            min_backoff: MIN_BACKOFF,
            max_backoff: MAX_BACKOFF,
            tick_interval: Some((patience / 2).max(Duration::from_millis(100))),
            ..WsConfig::default()
        };
        let session = Session {
            protocol,
            shared: shared.clone(),
            actions: Actions::new(),
            opening: None,
            sent: HashMap::new(),
            lookups: HashMap::new(),
            known: Known::default(),
            patience,
        };
        let (handle, events) = ws::spawn(session, config);
        let end = End(shared.clone());
        tokio::spawn(supervise(events, end));
        Self { shared, handle }
    }

    /// Adds a subscriber unless the session is over.
    fn add<P: Protocol>(&self, topics: &[Topic], sink: Sink, ready: Ready) -> Result<u64, Refusal> {
        let mut registry = self.shared.registry();
        if registry.closed {
            return Err(Refusal::Closed(sink, ready));
        }
        let mut all = registry.topics();
        all.extend(topics.iter().cloned());
        P::check(&all).map_err(Refusal::Full)?;
        let id = registry.next_id;
        registry.next_id += 1;
        registry.subscribers.push(Subscriber {
            id,
            topics: topics.to_vec(),
            sink,
            ready: Some(ready),
        });
        Ok(id)
    }

    fn sync(&self) {
        // An error means that the session has ended, which tells everybody.
        let _ = self.handle.send(Command::Sync);
    }
}

enum Refusal {
    Closed(Sink, Ready),
    Full(Error),
}

/// Closes the registry even if the Tokio runtime is shut down.
struct End(Arc<Shared>);

impl Drop for End {
    fn drop(&mut self) {
        let message = "the real-time session has ended";
        self.0.finish(&Error::new(ErrorKind::Unavailable, message));
    }
}

/// Ends the session when it fails or nobody needs it anymore.
async fn supervise(mut events: EventStream<Infallible>, end: End) {
    let shared = &end.0;
    loop {
        tokio::select! {
            event = events.next() => {
                if let Some(Err(error)) = event {
                    shared.finish(&error);
                }
                return;
            }
            () = shared.idle.notified() => {
                if shared.close_if_idle() {
                    return;
                }
            }
        }
    }
}

/// Removes a subscriber when its stream is dropped.
struct Subscription {
    hub: Hub,
    id: u64,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        drop(self.hub.shared.take(|one| one.id == self.id));
        self.hub.sync();
    }
}

/// The connection of a client, open while there are streams.
#[derive(Default)]
pub struct Connection(Mutex<Option<Hub>>);

impl Connection {
    /// Opens a stream of market data and returns once all topics are active.
    ///
    /// # Errors
    ///
    /// Fails when the venue refuses a topic or does not confirm all in time.
    pub async fn market<P: Protocol>(
        &self,
        protocol: impl Fn() -> P,
        settings: Settings,
        topics: &[Topic],
    ) -> Result<EventStream<MarketEvent>, Error> {
        let make_gap = |reason| MarketEvent::Gap {
            reason,
            instrument: None,
        };
        let (sender, events) = feed::channel(BUFFER, make_gap);
        let sink = Sink::Market(sender);
        let subscription = self.register(protocol, settings, topics, sink).await?;
        Ok(keep(events, subscription))
    }

    /// Like [`Connection::market`], for order events.
    ///
    /// # Errors
    ///
    /// Fails for the same reasons.
    pub async fn orders<P: Protocol>(
        &self,
        protocol: impl Fn() -> P,
        settings: Settings,
        topics: &[Topic],
    ) -> Result<EventStream<OrderEvent>, Error> {
        let (sender, events) = feed::channel(BUFFER, OrderEvent::Gap);
        let sink = Sink::Orders(sender);
        let subscription = self.register(protocol, settings, topics, sink).await?;
        Ok(keep(events, subscription))
    }

    async fn register<P: Protocol>(
        &self,
        protocol: impl Fn() -> P,
        settings: Settings,
        topics: &[Topic],
        sink: Sink,
    ) -> Result<Subscription, Error> {
        let deadline = Instant::now() + settings.timeout;
        let (ready, opened) = oneshot::channel();
        let start = || Hub::start(protocol(), settings);
        let subscription = self.add::<P>(start, topics, sink, ready)?;
        match timeout_at(deadline, opened).await {
            Ok(Ok(result)) => result?,
            Ok(Err(_)) => {
                let message = "the real-time session has ended";
                return Err(Error::new(ErrorKind::Unavailable, message));
            }
            Err(_) => {
                let trouble = subscription.hub.shared.registry().trouble.clone();
                return Err(trouble.unwrap_or_else(|| {
                    let message = "the stream could not connect in time";
                    Error::new(ErrorKind::Timeout, message)
                }));
            }
        }
        Ok(subscription)
    }

    fn add<P: Protocol>(
        &self,
        start: impl Fn() -> Hub,
        topics: &[Topic],
        mut sink: Sink,
        mut ready: Ready,
    ) -> Result<Subscription, Error> {
        let mut slot = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let hub = slot.get_or_insert_with(&start).clone();
            match hub.add::<P>(topics, sink, ready) {
                Ok(id) => {
                    hub.sync();
                    return Ok(Subscription { hub, id });
                }
                Err(Refusal::Closed(old_sink, old_ready)) => {
                    (sink, ready) = (old_sink, old_ready);
                    *slot = None;
                }
                Err(Refusal::Full(error)) => return Err(error),
            }
        }
    }
}

/// Ties a subscription to its stream.
fn keep<T: Send + 'static>(
    events: feed::Receiver<T>,
    subscription: Subscription,
) -> EventStream<T> {
    Box::pin(events.map(move |event| {
        let _ = &subscription;
        event
    }))
}

enum Command {
    /// The registry has changed.
    Sync,
    /// The current state of an order that a notice was about.
    Looked(Box<(OrderRef, Result<Order, Error>)>),
}

/// A topic that was requested on the current connection.
struct Requested {
    at: Instant,
    confirmed: bool,
}

struct Session<P> {
    protocol: P,
    shared: Arc<Shared>,
    /// What is still to be done.
    actions: Actions,
    /// When the connection was opened, until it accepts registrations.
    opening: Option<Instant>,
    sent: HashMap<Topic, Requested>,
    /// Orders being looked up, and whether that has to happen once more.
    lookups: HashMap<String, bool>,
    known: Known,
    /// Longest wait for a confirmation.
    patience: Duration,
}

type Out = Outbox<Infallible, Command>;

impl<P: Protocol> Session<P> {
    /// Requests what the subscribers need and drops the rest.
    fn sync(&mut self, out: &mut Out) {
        if self.opening.is_none() {
            let mut registry = self.shared.registry();
            let wanted = registry.topics();
            let surplus = self.sent.keys().filter(|topic| !wanted.contains(*topic));
            let surplus: Vec<_> = surplus.cloned().collect();
            if !surplus.is_empty() {
                self.sent.retain(|topic, _| wanted.contains(topic));
                // First, because registrations are limited.
                self.protocol
                    .request(Request::Remove, surplus, &mut self.actions);
            }
            for subscriber in &mut registry.subscribers {
                let mut missing = Vec::new();
                for topic in &subscriber.topics {
                    if !self.sent.contains_key(topic) {
                        let requested = Requested {
                            at: Instant::now(),
                            confirmed: false,
                        };
                        self.sent.insert(topic.clone(), requested);
                        missing.push(topic.clone());
                    }
                }
                if !missing.is_empty() {
                    self.protocol
                        .request(Request::Register, missing, &mut self.actions);
                }
            }
        }
        self.settle(out);
    }

    /// Tells everybody whose topics have all become active.
    fn settle(&self, out: &mut Out) {
        if self.opening.is_some() {
            return;
        }
        let mut registry = self.shared.registry();
        for subscriber in &mut registry.subscribers {
            let active = |topic| self.sent.get(topic).is_some_and(|sent| sent.confirmed);
            if !subscriber.topics.iter().all(active) {
                continue;
            }
            match subscriber.ready.take() {
                // An error means that the caller has given up.
                Some(ready) => drop(ready.send(Ok(()))),
                // Ignored unless the stream was interrupted.
                None => subscriber.sink.gap(GapReason::Reconnected),
            }
        }
        if self.sent.values().all(|sent| sent.confirmed) {
            registry.trouble = None;
            out.subscribed();
        }
    }

    /// Does everything that is to be done, which can lead to more.
    fn work(&mut self, out: &mut Out) {
        while let Some(action) = self.actions.pop_front() {
            match action {
                Action::Ready => {
                    self.opening = None;
                    self.sync(out);
                }
                Action::Confirmed(id, key) => {
                    let sent = self.sent.get_mut(&Topic { id, key });
                    // Anything else is no answer to a request.
                    if let Some(sent) = sent.filter(|sent| !sent.confirmed) {
                        sent.confirmed = true;
                        self.settle(out);
                    }
                }
                Action::Refused(id, key, error) => {
                    self.refuse(id, key.as_deref(), &error);
                    self.sync(out);
                }
                Action::Market(id, key, event) => self.market(id, &key, &event),
                Action::Notice(notice) => self.notice(&notice, out),
                Action::Garbage(subject) => self.report_garbage(subject),
                Action::Send(text) => out.send_text(text),
                Action::Pong(text) => out.send_pong(text),
            }
        }
    }

    /// Ends the streams that need a refused topic.
    fn refuse(&mut self, id: &str, key: Option<&str>, error: &Error) {
        tracing::warn!(%error, id, "the venue refused a real-time request");
        let open = self.sent.iter().filter(|(topic, sent)| {
            !sent.confirmed && topic.id == id && key.is_none_or(|key| topic.key == key)
        });
        let refused: Vec<_> = open.map(|(topic, _)| topic.clone()).collect();
        for topic in refused {
            self.sent.remove(&topic);
            for subscriber in self.shared.take(|one| one.topics.contains(&topic)) {
                subscriber.fail(error.clone());
            }
        }
    }

    /// Reports a message that could not be read to those it may concern.
    fn report_garbage(&self, subject: Option<Subject>) {
        tracing::warn!(?subject, "skipped a real-time message");
        for sink in self.shared.registry().active() {
            if subject.is_none_or(|subject| subject == sink.subject()) {
                sink.gap(GapReason::Undecodable);
            }
        }
    }

    fn market(&self, id: &str, key: &str, event: &MarketEvent) {
        let registry = self.shared.registry();
        for subscriber in &registry.subscribers {
            if let Sink::Market(feed) = &subscriber.sink
                && subscriber.wants(id, key)
            {
                feed.send(event.clone());
            }
        }
    }

    fn emit(&self, event: &OrderEvent) {
        for sink in self.shared.registry().active() {
            if let Sink::Orders(feed) = sink {
                feed.send(event.clone());
            }
        }
    }

    fn notice(&mut self, notice: &Notice, out: &mut Out) {
        if let Some(fill) = &notice.fill {
            self.emit(&OrderEvent::Fill(fill.clone()));
        }
        self.known.note(notice);
        for order in &notice.affected {
            let number = order.order_id.as_str();
            match self.lookups.get_mut(number) {
                Some(again) => *again = true,
                None => {
                    self.lookups.insert(number.to_owned(), false);
                    self.look_up(order.clone(), out);
                }
            }
        }
    }

    fn look_up(&self, order: OrderRef, out: &mut Out) {
        let client = self.protocol.client().clone();
        let least = self.known.about(order.order_id.as_str());
        out.run(async move {
            let result = find::<P>(&client, &order, least).await;
            Command::Looked(Box::new((order, result)))
        });
    }

    /// Remembers why there is no connection.
    fn trouble(&self, error: Error) -> Error {
        self.shared.registry().trouble = Some(error.clone());
        error
    }
}

/// Fetches an order. A notice can be faster than the history, and a state from
/// before it must not pass for the current one.
async fn find<P: Protocol>(
    client: &P::Client,
    order: &OrderRef,
    least: Least,
) -> Result<Order, Error> {
    let mut pause = LOOKUP_PAUSE;
    for attempt in 1.. {
        let error = match P::look_up(client, order).await {
            Ok(order) if least.is_met_by(&order) => return Ok(order),
            Ok(_) => {
                let message = "the history has not caught up with a notice";
                Error::new(ErrorKind::NotFound, message)
            }
            Err(error) if error.kind == ErrorKind::NotFound => error,
            Err(error) => return Err(error),
        };
        if attempt == LOOKUPS {
            return Err(error);
        }
        sleep(pause).await;
        pause *= 2;
    }
    unreachable!("the last attempt returns")
}

impl<P: Protocol> WsHandler for Session<P> {
    type Event = Infallible;
    type Command = Command;

    async fn target(&mut self) -> Result<WsTarget, Error> {
        let target = self.protocol.target().await;
        target.map_err(|error| self.trouble(error))
    }

    fn on_open(&mut self, out: &mut Out) -> Subscribed {
        self.opening = Some(Instant::now());
        self.actions.clear();
        self.sent.clear();
        self.lookups.clear();
        self.known = Known::default();
        self.protocol.open(&mut self.actions);
        self.work(out);
        Subscribed::Later
    }

    fn on_message(&mut self, message: WsMessage<'_>, out: &mut Out) -> Result<(), Error> {
        let result = match message {
            WsMessage::Text(text) => self.protocol.read(text, &mut self.actions),
            WsMessage::Binary(_) => {
                self.actions.push_back(Action::Garbage(None));
                Ok(())
            }
        };
        self.work(out);
        result.map_err(|error| self.trouble(error))
    }

    fn on_command(&mut self, command: Command, out: &mut Out) {
        match command {
            Command::Sync => self.sync(out),
            Command::Looked(looked) => {
                let (order, result) = *looked;
                let number = order.order_id.as_str().to_owned();
                let again = self.lookups.remove(&number) == Some(true);
                match result {
                    Ok(order) => self.emit(&OrderEvent::Update(order)),
                    // The next lookup covers this one.
                    Err(_) if again => {}
                    Err(error) => {
                        tracing::warn!(%error, "could not fetch an order after a notice");
                        // Other errors do not contradict the notice.
                        if error.kind == ErrorKind::NotFound {
                            self.known.forget(&number);
                        }
                        self.emit(&OrderEvent::Gap(GapReason::Unresolved));
                    }
                }
                if again {
                    self.lookups.insert(number, false);
                    self.look_up(order, out);
                }
            }
        }
        self.work(out);
    }

    /// A stream is active as soon as its own topics are, so interruptions are
    /// reported here and in `settle` instead.
    fn on_gap(&mut self, _: GapReason, _: &mut Out) {}

    fn on_close(&mut self) {
        for sink in self.shared.registry().active() {
            sink.gap(GapReason::Disconnected);
        }
    }

    /// Reconnects when a stream waits too long for the confirmation of a
    /// topic. New streams have a time limit of their own.
    fn on_tick(&mut self) -> ws::BoxFuture<Result<(), Error>> {
        let registry = self.shared.registry();
        let active = registry
            .subscribers
            .iter()
            .filter(|one| one.ready.is_none());
        let late = active.flat_map(|one| &one.topics).any(|topic| {
            let sent = self.sent.get(topic);
            sent.is_some_and(|sent| !sent.confirmed && sent.at.elapsed() >= self.patience)
        });
        let stuck = self.opening.is_some_and(|at| at.elapsed() >= self.patience);
        let result = match late || stuck || self.protocol.is_stuck(self.patience) {
            true => {
                let message = "the venue did not confirm a request";
                Err(Error::new(ErrorKind::Unavailable, message))
            }
            false => Ok(()),
        };
        Box::pin(async { result })
    }
}
