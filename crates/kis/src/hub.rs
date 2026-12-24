//! The one real-time connection an app key may have, shared by all streams.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cex_core::{
    Error, ErrorKind, EventStream, GapReason, InstrumentId, MarketEvent, Order, OrderEvent,
};
use cex_runtime::ws::{self, Outbox, Subscribed, WsConfig, WsHandle, WsHandler, WsMessage};
use cex_runtime::{Charge, Priority, Request, feed};
use futures_util::StreamExt;
use secrecy::ExposeSecret;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep, timeout_at};

use crate::client::{Kis, remaining};
use crate::error::{decode, from_response};
use crate::notice::{Cipher, Known, Least, NOTICES, NOTICES_PAPER, Notice};
use crate::stream::{BOOK, TRADES, read_book, read_trade};

/// Most registrations of one connection.
const MAX_TOPICS: usize = 41;
/// Events kept for a slow consumer.
const BUFFER: usize = 1024;
/// The venue blocks app keys that connect too often.
const MIN_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Longest wait for the confirmation of a topic after a reconnect.
const MAX_CONFIRMATION: Duration = Duration::from_secs(10);
/// How often to look for an order until the history has caught up with a
/// notice. The pause doubles.
const LOOKUPS: u32 = 4;
const LOOKUP_PAUSE: Duration = Duration::from_millis(500);

/// One registration at the venue.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Topic {
    /// Function, such as trades.
    pub(crate) id: &'static str,
    /// Product code or user.
    pub(crate) key: String,
}

/// Where the events of a stream go.
pub(crate) enum Sink {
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
pub(crate) struct Hub {
    shared: Arc<Shared>,
    handle: WsHandle<Command>,
}

impl Hub {
    fn start(client: &Kis) -> Self {
        let shared = Arc::new(Shared::default());
        let http = &client.inner.config.http;
        let patience = client.inner.config.timeout.min(MAX_CONFIRMATION);
        let config = WsConfig {
            local_ip: http.local_ip,
            connect_timeout: http.connect_timeout,
            min_backoff: MIN_BACKOFF,
            max_backoff: MAX_BACKOFF,
            tick_interval: Some((patience / 2).max(Duration::from_millis(100))),
            ..WsConfig::default()
        };
        let session = Session {
            client: client.clone(),
            shared: shared.clone(),
            approval: String::new(),
            sent: HashMap::new(),
            cipher: None,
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
    fn add(&self, topics: &[Topic], sink: Sink, ready: Ready) -> Result<u64, Refusal> {
        let mut registry = self.shared.registry();
        if registry.closed {
            return Err(Refusal::Closed(sink, ready));
        }
        let mut all = registry.topics();
        all.extend(topics.iter().cloned());
        if all.len() > MAX_TOPICS {
            return Err(Refusal::Full);
        }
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
    Full,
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
pub(crate) struct Subscription {
    hub: Hub,
    id: u64,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        drop(self.hub.shared.take(|one| one.id == self.id));
        self.hub.sync();
    }
}

impl Kis {
    /// Registers topics and returns once they are active. `sink` receives
    /// their events until the subscription is dropped.
    async fn register(&self, topics: &[Topic], sink: Sink) -> Result<Subscription, Error> {
        let deadline = self.deadline();
        let (ready, opened) = oneshot::channel();
        let subscription = self.add_subscriber(topics, sink, ready)?;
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

    fn add_subscriber(
        &self,
        topics: &[Topic],
        mut sink: Sink,
        mut ready: Ready,
    ) -> Result<Subscription, Error> {
        let slot = &self.inner.hub;
        let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let hub = slot.get_or_insert_with(|| Hub::start(self)).clone();
            match hub.add(topics, sink, ready) {
                Ok(id) => {
                    hub.sync();
                    return Ok(Subscription { hub, id });
                }
                Err(Refusal::Closed(old_sink, old_ready)) => {
                    (sink, ready) = (old_sink, old_ready);
                    *slot = None;
                }
                Err(Refusal::Full) => {
                    let message = "KIS allows 41 real-time registrations per app key";
                    return Err(Error::new(ErrorKind::Validation, message));
                }
            }
        }
    }

    pub(crate) async fn market_feed(
        &self,
        topics: &[Topic],
    ) -> Result<EventStream<MarketEvent>, Error> {
        let make_gap = |reason| MarketEvent::Gap {
            reason,
            instrument: None,
        };
        let (sender, events) = feed::channel(BUFFER, make_gap);
        let subscription = self.register(topics, Sink::Market(sender)).await?;
        Ok(keep(events, subscription))
    }

    pub(crate) async fn order_feed(
        &self,
        topics: &[Topic],
    ) -> Result<EventStream<OrderEvent>, Error> {
        let (sender, events) = feed::channel(BUFFER, OrderEvent::Gap);
        let subscription = self.register(topics, Sink::Orders(sender)).await?;
        Ok(keep(events, subscription))
    }

    /// Fetches the key that opens a connection.
    async fn approval(&self) -> Result<String, Error> {
        #[derive(Deserialize)]
        struct Approval {
            approval_key: String,
        }
        let config = &self.inner.config;
        let body = json!({
            "grant_type": "client_credentials",
            "appkey": config.credentials.key.expose_secret(),
            "secretkey": config.credentials.secret.expose_secret(),
        })
        .to_string();
        let url = format!("{}/oauth2/Approval", config.endpoints.rest);
        let build = || {
            let request = Request::post(url.clone()).body(body.clone());
            Ok(request.header("content-type", "application/json; charset=utf-8"))
        };
        let charges = [Charge::new(self.inner.approvals.clone(), 1)];
        let limit = remaining(self.deadline());
        let executor = &self.inner.executor;
        let response = executor
            .query(&charges, Priority::Order, limit, build)
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(from_response(&response));
        }
        Ok(decode::<Approval>(&response.body)?.approval_key)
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
    Looked(Box<Notice>, String, Box<Result<Order, Error>>),
}

#[derive(Deserialize)]
struct Control {
    header: ControlHeader,
    body: Option<ControlBody>,
}

#[derive(Deserialize)]
struct ControlHeader {
    tr_id: String,
    tr_key: Option<String>,
}

#[derive(Deserialize)]
struct ControlBody {
    rt_cd: String,
    msg_cd: String,
    #[serde(default)]
    msg1: String,
    output: Option<Cipher>,
}

/// A topic that was requested on the current connection.
struct Requested {
    at: Instant,
    confirmed: bool,
}

struct Session {
    client: Kis,
    shared: Arc<Shared>,
    approval: String,
    sent: HashMap<Topic, Requested>,
    /// Key of the order notices.
    cipher: Option<Cipher>,
    /// Orders being looked up, and whether that has to happen once more.
    lookups: HashMap<String, bool>,
    known: Known,
    /// Longest wait for a confirmation.
    patience: Duration,
}

type Out = Outbox<Infallible, Command>;

impl Session {
    fn request(&self, kind: &str, topic: &Topic) -> String {
        json!({
            "header": {
                "approval_key": self.approval,
                "custtype": "P",
                "tr_type": kind,
                "content-type": "utf-8",
            },
            "body": {"input": {"tr_id": topic.id, "tr_key": topic.key}},
        })
        .to_string()
    }

    /// Requests what the subscribers need and drops the rest.
    fn sync(&mut self, out: &mut Out) {
        let wanted = self.shared.registry().topics();
        let surplus = self.sent.keys().filter(|topic| !wanted.contains(*topic));
        let surplus: Vec<_> = surplus.cloned().collect();
        // First, because registrations are limited.
        for topic in surplus {
            out.send_text(self.request("2", &topic));
            self.sent.remove(&topic);
        }
        for topic in wanted {
            if !self.sent.contains_key(&topic) {
                out.send_text(self.request("1", &topic));
                let requested = Requested {
                    at: Instant::now(),
                    confirmed: false,
                };
                self.sent.insert(topic, requested);
            }
        }
        self.settle(out);
    }

    /// Tells everybody whose topics have all become active.
    fn settle(&self, out: &mut Out) {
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

    fn control(&mut self, text: &str, out: &mut Out) -> Result<(), Error> {
        let Ok(control) = serde_json::from_str::<Control>(text) else {
            self.report_garbage(None);
            return Ok(());
        };
        if control.header.tr_id == "PINGPONG" {
            // The official samples answer with a pong frame.
            out.send_pong(text);
            return Ok(());
        }
        let Some(body) = control.body else {
            return Ok(());
        };
        let id = control.header.tr_id.as_str();
        let key = control.header.tr_key.as_deref().unwrap_or_default();
        match body.msg_cd.as_str() {
            // An earlier request to end a registration, successful or not.
            "OPSP0001" | "OPSP0003" => return Ok(()),
            // The approval is invalid, or another session of the app key is
            // still open. A new connection can solve both.
            code @ ("OPSP0011" | "OPSP8996") => {
                let error = Error::new(ErrorKind::Unavailable, body.msg1).with_venue_code(code);
                self.shared.registry().trouble = Some(error.clone());
                return Err(error);
            }
            code if body.rt_cd == "0" || code == "OPSP0002" => {
                let mut sent = self.sent.iter_mut();
                let answered = sent
                    .find(|(topic, sent)| !sent.confirmed && topic.id == id && topic.key == key);
                // Anything else is no answer to a request.
                if let Some((_, sent)) = answered {
                    if [NOTICES, NOTICES_PAPER].contains(&id) {
                        // A repeated registration can come without the key.
                        let new = body.output.filter(Cipher::is_usable);
                        self.cipher = new.or(self.cipher.take());
                    }
                    // Without the key the notices cannot be read. `on_tick`
                    // and the time limit of new streams end the wait.
                    sent.confirmed =
                        ![NOTICES, NOTICES_PAPER].contains(&id) || self.cipher.is_some();
                }
            }
            code => {
                let error = Error::new(ErrorKind::Venue, body.msg1).with_venue_code(code);
                self.refuse(id, key, &error);
                self.sync(out);
            }
        }
        self.settle(out);
        Ok(())
    }

    /// Ends the streams that need a refused topic.
    fn refuse(&mut self, id: &str, key: &str, error: &Error) {
        tracing::warn!(%error, id, "the venue refused a real-time request");
        let open = self.sent.iter().filter(|(topic, sent)| {
            // Some errors do not say which key they are about.
            !sent.confirmed && topic.id == id && (key.is_empty() || topic.key == key)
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
    fn report_garbage(&self, id: Option<&str>) {
        tracing::warn!(id, "skipped a real-time message");
        for sink in self.shared.registry().active() {
            let concerned = match (sink, id) {
                (_, None) => true,
                (Sink::Market(_), Some(id)) => [TRADES, BOOK].contains(&id),
                (Sink::Orders(_), Some(id)) => [NOTICES, NOTICES_PAPER].contains(&id),
            };
            if concerned {
                sink.gap(GapReason::Undecodable);
            }
        }
    }

    /// Handles `encrypted|function|count|fields`.
    fn data(&mut self, text: &str, out: &mut Out) {
        let mut parts = text.splitn(4, '|');
        let (Some(encrypted), Some(id), Some(count), Some(content)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return self.report_garbage(None);
        };
        let encrypted = encrypted == "1";
        if self.records(encrypted, id, count, content, out).is_none() {
            self.report_garbage(Some(id));
        }
    }

    fn records(
        &mut self,
        encrypted: bool,
        id: &str,
        count: &str,
        content: &str,
        out: &mut Out,
    ) -> Option<()> {
        // The connection is not protected, so the message itself does not
        // decide whether it has to be encrypted.
        if [NOTICES, NOTICES_PAPER].contains(&id) && !encrypted {
            return None;
        }
        let decrypted;
        let content = if encrypted {
            decrypted = self.cipher.as_ref()?.decrypt(content)?;
            &decrypted
        } else {
            content
        };
        let fields: Vec<&str> = content.split('^').collect();
        let count: usize = count.parse().ok().filter(|count| *count > 0)?;
        // The venue may append fields, so only their number per record counts.
        if !fields.len().is_multiple_of(count) {
            return None;
        }
        for record in fields.chunks(fields.len() / count) {
            match id {
                TRADES | BOOK => self.market_record(id, record)?,
                NOTICES | NOTICES_PAPER => self.notice(record, out)?,
                _ => {}
            }
        }
        Some(())
    }

    fn market_record(&self, id: &str, record: &[&str]) -> Option<()> {
        let code = *record.first()?;
        let instrument = InstrumentId::new(self.client.inner.venue.clone(), code);
        let event = match id {
            TRADES => MarketEvent::Trade(read_trade(instrument, record)?),
            _ => MarketEvent::Book(read_book(instrument, self.client.today(), record)?),
        };
        let registry = self.shared.registry();
        for subscriber in &registry.subscribers {
            if let Sink::Market(feed) = &subscriber.sink
                && subscriber.wants(id, code)
            {
                feed.send(event.clone());
            }
        }
        Some(())
    }

    fn emit(&self, event: &OrderEvent) {
        for sink in self.shared.registry().active() {
            if let Sink::Orders(feed) = sink {
                feed.send(event.clone());
            }
        }
    }

    fn notice(&mut self, record: &[&str], out: &mut Out) -> Option<()> {
        let notice = Notice::read(self.client.today(), record)?;
        // One user can have several accounts.
        let account = self.client.account().ok()?;
        if !notice.concerns(account) {
            return Some(());
        }
        if let Some(fill) = notice.fill(&self.client) {
            self.emit(&OrderEvent::Fill(fill));
        }
        notice.note(&mut self.known);
        for number in notice.affected() {
            match self.lookups.get_mut(&number) {
                Some(again) => *again = true,
                None => {
                    self.lookups.insert(number.clone(), false);
                    self.look_up(notice.clone(), number, out);
                }
            }
        }
        Some(())
    }

    fn look_up(&self, notice: Notice, number: String, out: &mut Out) {
        let client = self.client.clone();
        let least = self.known.about(&number);
        out.run(async move {
            let result = find(&client, &notice, &number, least).await;
            Command::Looked(Box::new(notice), number, Box::new(result))
        });
    }
}

/// Fetches an order. A notice can be faster than the history, and a state from
/// before it must not pass for the current one.
async fn find(client: &Kis, notice: &Notice, number: &str, least: Least) -> Result<Order, Error> {
    use cex_core::OrderQuery;
    let reference = notice.reference(client, number);
    let mut pause = LOOKUP_PAUSE;
    for attempt in 1.. {
        let error = match client.order(&reference).await {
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

impl WsHandler for Session {
    type Event = Infallible;
    type Command = Command;

    async fn target(&mut self) -> Result<ws::WsTarget, Error> {
        self.approval = match self.client.approval().await {
            Ok(approval) => approval,
            Err(error) => {
                self.shared.registry().trouble = Some(error.clone());
                return Err(error);
            }
        };
        let base = &self.client.inner.config.endpoints.stream;
        Ok(ws::WsTarget::new(format!("{base}/tryitout")))
    }

    fn on_open(&mut self, out: &mut Out) -> Subscribed {
        self.sent.clear();
        self.lookups.clear();
        self.cipher = None;
        self.known = Known::default();
        self.sync(out);
        Subscribed::Later
    }

    fn on_message(&mut self, message: WsMessage<'_>, out: &mut Out) -> Result<(), Error> {
        match message {
            WsMessage::Text(text) if text.starts_with(['0', '1']) => self.data(text, out),
            WsMessage::Text(text) => self.control(text, out)?,
            WsMessage::Binary(_) => self.report_garbage(None),
        }
        Ok(())
    }

    fn on_command(&mut self, command: Command, out: &mut Out) {
        match command {
            Command::Sync => self.sync(out),
            Command::Looked(notice, number, result) => {
                let again = self.lookups.remove(&number) == Some(true);
                match *result {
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
                    self.lookups.insert(number.clone(), false);
                    self.look_up(*notice, number, out);
                }
            }
        }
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
        let result = match late {
            true => {
                let message = "the venue did not confirm a registration";
                Err(Error::new(ErrorKind::Unavailable, message))
            }
            false => Ok(()),
        };
        Box::pin(async { result })
    }
}
