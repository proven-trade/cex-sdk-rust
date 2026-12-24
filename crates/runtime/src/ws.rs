//! WebSocket sessions that survive disconnects.
//!
//! [`spawn`] starts a task that owns one connection at a time. It reconnects
//! with a growing delay, and a [`WsHandler`] supplies what is specific to a
//! venue: where to connect, what to subscribe to and what messages mean.
//!
//! The underlying `tungstenite` library logs URLs, headers and messages at the
//! `trace` level. These can contain keys, so applications must not enable
//! `trace` for `tungstenite` and `tokio_tungstenite`.

use std::convert::Infallible;
use std::future::{Future, pending};
use std::net::{IpAddr, SocketAddr};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use cex_core::{Error, ErrorKind, EventStream, GapReason};
use futures_util::stream::{self, FuturesUnordered};
use futures_util::{SinkExt, StreamExt};
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::net::{TcpSocket, TcpStream, lookup_host};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{
    Instant, Interval, MissedTickBehavior, interval_at, sleep, sleep_until, timeout,
};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream, client_async_tls_with_config};

use crate::limit::MAX_BLOCK;

/// A boxed future that borrows nothing.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Session settings.
#[derive(Clone, Debug)]
pub struct WsConfig {
    /// Local address to connect from. `None` lets the system choose.
    pub local_ip: Option<IpAddr>,
    /// Time limit for each of finding the target, connecting and writing one
    /// message.
    pub connect_timeout: Duration,
    /// Silence after which a ping is sent.
    pub ping_interval: Duration,
    /// Silence after which the connection counts as dead.
    pub idle_timeout: Duration,
    /// How often [`WsHandler::on_tick`] runs. `None` turns it off.
    pub tick_interval: Option<Duration>,
    /// Delay before the first reconnect. It doubles with each failure.
    pub min_backoff: Duration,
    /// Longest delay between reconnects.
    pub max_backoff: Duration,
    /// Events kept for a slow consumer before they are discarded, at least 4.
    pub buffer: usize,
}

impl Default for WsConfig {
    fn default() -> Self {
        Self {
            local_ip: None,
            connect_timeout: Duration::from_secs(10),
            ping_interval: Duration::from_secs(15),
            idle_timeout: Duration::from_secs(30),
            tick_interval: None,
            min_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(30),
            buffer: 1024,
        }
    }
}

/// Where to connect. It has no `Debug`, because URLs can contain keys.
#[derive(Clone)]
pub struct WsTarget {
    url: String,
    headers: Vec<(&'static str, String)>,
}

impl WsTarget {
    /// Creates a target from a `ws://` or `wss://` URL.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            headers: Vec::new(),
        }
    }

    /// Adds a header to the handshake.
    #[must_use]
    pub fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }
}

/// A received data message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WsMessage<'a> {
    /// Text message.
    Text(&'a str),
    /// Binary message.
    Binary(&'a [u8]),
}

/// Whether subscriptions are active once [`WsHandler::on_open`] returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subscribed {
    /// They are part of the URL, so nothing can be missed from now on.
    Now,
    /// The venue confirms them with a message. The handler calls
    /// [`Outbox::subscribed`] when it arrives.
    Later,
}

/// Collects what a handler wants to do. `E` are its events, `C` its commands.
pub struct Outbox<E, C> {
    events: mpsc::Sender<Result<E, Error>>,
    lagged: bool,
    subscribed: bool,
    frames: Vec<Message>,
    tasks: FuturesUnordered<BoxFuture<C>>,
}

impl<E, C> Outbox<E, C> {
    /// Passes an event to the consumer.
    ///
    /// If the consumer is too slow, this and all later events are discarded
    /// until it has made room for half the buffer. Then [`WsHandler::on_gap`]
    /// is called with [`GapReason::Lagged`].
    pub fn emit(&mut self, event: E) {
        if !self.lagged {
            let result = self.events.try_send(Ok(event));
            self.lagged = matches!(result, Err(TrySendError::Full(_)));
        }
    }

    /// Sends a text message to the server after the current callback.
    pub fn send_text(&mut self, text: impl Into<String>) {
        self.frames.push(Message::text(text.into()));
    }

    /// Sends a pong frame after the current callback, for venues that expect one
    /// in response to a message of their own.
    pub fn send_pong(&mut self, content: impl Into<Vec<u8>>) {
        self.frames.push(Message::Pong(content.into().into()));
    }

    /// Reports that all subscriptions are active, see [`Subscribed::Later`].
    pub fn subscribed(&mut self) {
        self.subscribed = true;
    }

    /// Runs a future beside the session and passes its result to
    /// [`WsHandler::on_command`]. It is dropped if the connection ends first.
    pub fn run(&mut self, future: impl Future<Output = C> + Send + 'static) {
        self.tasks.push(Box::pin(future));
    }
}

/// The venue-specific part of a session.
///
/// Errors of kind `Authentication`, `Permission`, `Validation` and
/// `Unsupported` end the stream, because trying again cannot help. All other
/// errors cause a reconnect.
pub trait WsHandler: Send + 'static {
    /// What consumers receive.
    type Event: Send + 'static;
    /// What [`WsHandle::send`] accepts. Use [`Infallible`] for nothing.
    type Command: Send + 'static;

    /// Returns where to connect. Called before every connection attempt.
    fn target(&mut self) -> impl Future<Output = Result<WsTarget, Error>> + Send;

    /// Called after every successful connection, to subscribe.
    fn on_open(&mut self, out: &mut Outbox<Self::Event, Self::Command>) -> Subscribed;

    /// Called when a connection attempt failed or a connection ended and
    /// another attempt follows, even if the subscriptions were not all active.
    /// Most handlers need only [`WsHandler::on_gap`].
    fn on_close(&mut self) {}

    /// Handles one message.
    ///
    /// # Errors
    ///
    /// See the trait documentation.
    fn on_message(
        &mut self,
        message: WsMessage<'_>,
        out: &mut Outbox<Self::Event, Self::Command>,
    ) -> Result<(), Error>;

    /// Handles a command. Commands sent while disconnected arrive after
    /// [`WsHandler::on_open`].
    fn on_command(&mut self, command: Self::Command, out: &mut Outbox<Self::Event, Self::Command>);

    /// Tells the consumer that events may be missing.
    ///
    /// An interruption causes [`GapReason::Disconnected`] at once and
    /// [`GapReason::Reconnected`] when the subscriptions are active again.
    fn on_gap(&mut self, reason: GapReason, out: &mut Outbox<Self::Event, Self::Command>);

    /// Starts periodic work such as extending a key. Messages are handled
    /// while it runs.
    fn on_tick(&mut self) -> BoxFuture<Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }
}

/// Sends commands to a session.
#[derive(Debug)]
pub struct WsHandle<C> {
    commands: mpsc::UnboundedSender<C>,
}

impl<C> Clone for WsHandle<C> {
    fn clone(&self) -> Self {
        Self {
            commands: self.commands.clone(),
        }
    }
}

impl<C> WsHandle<C> {
    /// Queues a command.
    ///
    /// # Errors
    ///
    /// Fails when the session has ended.
    pub fn send(&self, command: C) -> Result<(), Error> {
        self.commands
            .send(command)
            .map_err(|_| Error::new(ErrorKind::Unavailable, "the WebSocket session has ended"))
    }
}

/// Starts a session on the current Tokio runtime.
///
/// The session ends when the stream is dropped or yields an error.
///
/// # Panics
///
/// Panics outside a Tokio runtime.
pub fn spawn<H: WsHandler>(
    handler: H,
    config: WsConfig,
) -> (WsHandle<H::Command>, EventStream<H::Event>) {
    start(handler, config, None)
}

/// Like [`spawn`], but returns only once the subscriptions are active.
///
/// # Errors
///
/// Fails when an error is final, or when there is no connection after `limit`.
///
/// # Panics
///
/// Panics outside a Tokio runtime.
pub async fn open<H: WsHandler>(
    handler: H,
    config: WsConfig,
    limit: Duration,
) -> Result<(WsHandle<H::Command>, EventStream<H::Event>), Error> {
    let (ready, opened) = oneshot::channel();
    let (handle, mut events) = start(handler, config, Some(ready));
    match timeout(limit, opened).await {
        Ok(Ok(())) => return Ok((handle, events)),
        Ok(Err(_)) => {}
        Err(_) => {
            let message = "the stream could not connect in time";
            return Err(Error::new(ErrorKind::Timeout, message));
        }
    }
    // The session has ended, and its error is the last item.
    while let Some(event) = events.next().await {
        event?;
    }
    Err(disconnected())
}

fn start<H: WsHandler>(
    handler: H,
    config: WsConfig,
    ready: Option<oneshot::Sender<()>>,
) -> (WsHandle<H::Command>, EventStream<H::Event>) {
    let (events, mut receiver) = mpsc::channel(config.buffer.max(4));
    let (commands, command_receiver) = mpsc::unbounded_channel();
    let session = Session {
        handler,
        config,
        commands: command_receiver,
        out: Outbox {
            events: events.clone(),
            lagged: false,
            subscribed: false,
            frames: Vec::new(),
            tasks: FuturesUnordered::new(),
        },
        link: Link::New,
        ready,
    };
    tokio::spawn(async move {
        tokio::select! {
            () = events.closed() => {}
            error = session.supervise() => {
                // A send error means that nobody is listening anymore.
                let _ = events.send(Err(error)).await;
            }
        }
    });
    let stream = stream::poll_fn(move |context| receiver.poll_recv(context));
    (WsHandle { commands }, Box::pin(stream))
}

/// What the consumer knows about the connection.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Link {
    /// Never subscribed so far.
    New,
    Up,
    /// Subscribed before, but interrupted.
    Down,
}

struct Session<H: WsHandler> {
    handler: H,
    config: WsConfig,
    commands: mpsc::UnboundedReceiver<H::Command>,
    out: Outbox<H::Event, H::Command>,
    link: Link,
    /// Tells [`open`] that the subscriptions are active.
    ready: Option<oneshot::Sender<()>>,
}

impl<H: WsHandler> Session<H> {
    /// Reconnects until an error is final.
    async fn supervise(mut self) -> Error {
        let mut backoff = self.config.min_backoff;
        loop {
            let started = Instant::now();
            let Err(error) = self.connect_and_run().await;
            if is_final(error.kind) {
                return error;
            }
            self.handler.on_close();
            if self.link == Link::Up {
                self.link = Link::Down;
                self.handler.on_gap(GapReason::Disconnected, &mut self.out);
            }
            if started.elapsed() >= self.config.max_backoff {
                backoff = self.config.min_backoff;
            }
            let delay = backoff
                .mul_f64(0.5 + fastrand::f64() / 2.0)
                .max(error.retry_after.unwrap_or_default().min(MAX_BLOCK));
            tracing::warn!(%error, ?delay, "WebSocket session interrupted, reconnecting");
            self.reporting_lag(sleep(delay)).await;
            backoff = (backoff * 2).min(self.config.max_backoff);
        }
    }

    async fn connect_and_run(&mut self) -> Result<Infallible, Error> {
        let limit = self.config.connect_timeout;
        let target = timeout(limit, self.handler.target())
            .await
            .map_err(|_| Error::new(ErrorKind::Timeout, "finding the target took too long"))??;
        let connecting = timeout(limit, connect(target, self.config.clone()));
        let mut socket = self
            .reporting_lag(connecting)
            .await
            .map_err(|_| Error::new(ErrorKind::Timeout, "connecting took too long"))??;
        self.out.frames.clear();
        self.out.tasks.clear();
        self.out.subscribed = false;
        if self.handler.on_open(&mut self.out) == Subscribed::Now {
            self.out.subscribed = true;
        }
        self.flush(&mut socket).await?;
        self.run(socket).await
    }

    /// Waits for a future that has nothing to do with the consumer, while
    /// still telling a slow consumer what it missed.
    async fn reporting_lag<T>(&mut self, future: impl Future<Output = T>) -> T {
        let events = self.out.events.clone();
        let mut future = pin!(future);
        loop {
            tokio::select! {
                output = &mut future => return output,
                () = caught_up(&events), if self.out.lagged => self.report_lag(),
            }
        }
    }

    fn report_lag(&mut self) {
        self.out.lagged = false;
        self.handler.on_gap(GapReason::Lagged, &mut self.out);
        if self.link == Link::Down {
            // The original report may have been discarded.
            self.handler.on_gap(GapReason::Disconnected, &mut self.out);
        }
    }

    async fn run(&mut self, mut socket: Socket) -> Result<Infallible, Error> {
        let events = self.out.events.clone();
        let mut commands_open = true;
        let mut ticks = self.config.tick_interval.map(|period| {
            let mut ticks = interval_at(Instant::now() + period, period);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            ticks
        });
        let mut tick: Option<BoxFuture<Result<(), Error>>> = None;
        let mut heard = Instant::now();
        let mut pinged = false;
        let mut watchdog = pin!(sleep_until(heard + self.config.ping_interval));
        loop {
            tokio::select! {
                message = socket.next() => {
                    heard = Instant::now();
                    pinged = false;
                    let message = match message {
                        Some(message) => message.map_err(|error| describe(&error))?,
                        None => return Err(disconnected()),
                    };
                    let message = match &message {
                        Message::Text(text) => WsMessage::Text(text.as_str()),
                        Message::Binary(bytes) => WsMessage::Binary(bytes),
                        Message::Close(_) => return Err(disconnected()),
                        _ => continue,
                    };
                    self.handler.on_message(message, &mut self.out)?;
                }
                command = self.commands.recv(), if commands_open => match command {
                    Some(command) => self.handler.on_command(command, &mut self.out),
                    None => commands_open = false,
                },
                Some(command) = self.out.tasks.next(), if !self.out.tasks.is_empty() => {
                    self.handler.on_command(command, &mut self.out);
                }
                () = caught_up(&events), if self.out.lagged => self.report_lag(),
                () = next_tick(&mut ticks), if tick.is_none() => {
                    tick = Some(self.handler.on_tick());
                }
                result = finish(&mut tick) => {
                    tick = None;
                    result?;
                }
                () = &mut watchdog => {
                    let now = Instant::now();
                    let dead = heard + self.config.idle_timeout;
                    if now >= dead {
                        return Err(Error::new(ErrorKind::Timeout, "the connection went silent"));
                    }
                    if !pinged && now >= heard + self.config.ping_interval {
                        pinged = true;
                        self.out.frames.push(Message::Ping(bytes::Bytes::new()));
                    }
                    let next = if pinged { dead } else { heard + self.config.ping_interval };
                    watchdog.as_mut().reset(next.min(dead));
                }
            }
            self.flush(&mut socket).await?;
        }
    }

    /// Carries out what the last callback asked for.
    async fn flush(&mut self, socket: &mut Socket) -> Result<(), Error> {
        if self.out.subscribed && self.link != Link::Up {
            let interrupted = self.link == Link::Down;
            self.link = Link::Up;
            if let Some(ready) = self.ready.take() {
                // Nobody waits if the caller has given up.
                let _ = ready.send(());
            }
            if interrupted {
                self.handler.on_gap(GapReason::Reconnected, &mut self.out);
            }
        }
        for frame in self.out.frames.drain(..) {
            timeout(self.config.connect_timeout, socket.send(frame))
                .await
                .map_err(|_| Error::new(ErrorKind::Timeout, "writing took too long"))?
                .map_err(|error| describe(&error))?;
        }
        Ok(())
    }
}

/// Resolves once half the buffer is free. Resuming earlier would only fill it
/// with gap reports.
async fn caught_up<T>(events: &mpsc::Sender<T>) {
    // An error means that nobody is listening, which ends the session anyway.
    let _ = events.reserve_many(events.max_capacity() / 2).await;
}

async fn next_tick(ticks: &mut Option<Interval>) {
    match ticks {
        Some(ticks) => {
            ticks.tick().await;
        }
        None => pending().await,
    }
}

async fn finish(tick: &mut Option<BoxFuture<Result<(), Error>>>) -> Result<(), Error> {
    match tick {
        Some(tick) => tick.await,
        None => pending().await,
    }
}

fn is_final(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::Authentication
            | ErrorKind::Permission
            | ErrorKind::Validation
            | ErrorKind::Unsupported
    )
}

async fn connect(target: WsTarget, config: WsConfig) -> Result<Socket, Error> {
    let invalid = |what: &str| Error::new(ErrorKind::Validation, format!("invalid {what}"));
    let mut request = target
        .url
        .into_client_request()
        .map_err(|_| invalid("WebSocket URL"))?;
    for (name, value) in target.headers {
        let header = HeaderName::try_from(name).map_err(|_| invalid("header name"))?;
        let value = HeaderValue::try_from(value)
            .map_err(|_| invalid(&format!("value of header `{name}`")))?;
        request.headers_mut().insert(header, value);
    }
    let uri = request.uri();
    let secure = match uri.scheme_str() {
        Some("wss") => true,
        Some("ws") => false,
        _ => return Err(invalid("WebSocket URL")),
    };
    let host = uri.host().ok_or_else(|| invalid("WebSocket URL"))?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
    let stream = open_tcp(host, port, &config)
        .await
        .map_err(|error| Error::new(ErrorKind::Network, error.to_string()))?;
    let connector = if secure {
        Connector::Rustls(tls_config()?)
    } else {
        Connector::Plain
    };
    let (socket, _) = client_async_tls_with_config(request, stream, None, Some(connector))
        .await
        .map_err(|error| describe(&error))?;
    Ok(socket)
}

async fn open_tcp(host: &str, port: u16, config: &WsConfig) -> std::io::Result<TcpStream> {
    let local_ip = config.local_ip;
    // Leaves time to try another address when one does not answer.
    let limit = config.connect_timeout / 3;
    let mut failure = std::io::Error::other("the host has no usable address");
    for address in lookup_host((host, port)).await? {
        if local_ip.is_some_and(|local| local.is_ipv4() != address.is_ipv4()) {
            continue;
        }
        match timeout(limit, open_address(address, local_ip)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(error)) => failure = error,
            Err(_) => failure = std::io::ErrorKind::TimedOut.into(),
        }
    }
    Err(failure)
}

async fn open_address(address: SocketAddr, local_ip: Option<IpAddr>) -> std::io::Result<TcpStream> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    if let Some(local) = local_ip {
        socket.bind(SocketAddr::new(local, 0))?;
    }
    let stream = socket.connect(address).await?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

/// Names the crypto provider explicitly. The implicit choice panics when an
/// application links more than one.
fn tls_config() -> Result<Arc<rustls::ClientConfig>, Error> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .and_then(BuilderVerifierExt::with_platform_verifier)
        .map_err(|error| Error::new(ErrorKind::Network, error.to_string()))?
        .with_no_client_auth();
    Ok(Arc::new(config))
}

fn disconnected() -> Error {
    Error::new(ErrorKind::Network, "the server closed the connection")
}

/// Never includes the URL, which can contain keys.
fn describe(error: &tungstenite::Error) -> Error {
    match error {
        tungstenite::Error::Http(response) => {
            let status = response.status().as_u16();
            let mut error = Error::new(
                ErrorKind::Unavailable,
                format!("the WebSocket handshake was refused with HTTP {status}"),
            );
            error.venue_code = Some(status.to_string());
            error.retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok()?.trim().parse().ok())
                .map(Duration::from_secs);
            error
        }
        tungstenite::Error::Url(_) => Error::new(ErrorKind::Validation, "invalid WebSocket URL"),
        other => Error::new(ErrorKind::Network, other.to_string()),
    }
}
