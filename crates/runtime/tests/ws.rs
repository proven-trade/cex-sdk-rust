//! WebSocket session behavior against a local server.

use std::collections::VecDeque;
use std::future::{pending, ready};
use std::net::SocketAddr;
use std::time::Duration;

use cex_core::{Error, ErrorKind, EventStream, GapReason};
use cex_runtime::ws::{
    BoxFuture, Outbox, Subscribed, WsConfig, WsHandler, WsMessage, WsTarget, spawn,
};
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, accept_async};

type Socket = WebSocketStream<TcpStream>;

const SHORT: Duration = Duration::from_millis(300);

#[derive(Debug, PartialEq)]
enum Event {
    Text(String),
    Gap(GapReason),
}

fn text(value: &str) -> Event {
    Event::Text(value.into())
}

#[derive(Clone, Copy)]
enum Tick {
    Hang,
    Fail,
}

/// Subscribes on open and passes text through.
struct Probe {
    url: String,
    /// Failures to report before the URL is handed out.
    failures: VecDeque<ErrorKind>,
    tick: Tick,
    /// When subscriptions count as active.
    subscribed: Subscribed,
}

impl WsHandler for Probe {
    type Event = Event;
    type Command = String;

    async fn target(&mut self) -> Result<WsTarget, Error> {
        match self.failures.pop_front() {
            Some(kind) => Err(Error::new(kind, "refused")),
            None => Ok(WsTarget::new(self.url.clone())),
        }
    }

    fn on_open(&mut self, out: &mut Outbox<Event, String>) -> Subscribed {
        out.send_text("subscribe");
        self.subscribed
    }

    fn on_message(
        &mut self,
        message: WsMessage<'_>,
        out: &mut Outbox<Event, String>,
    ) -> Result<(), Error> {
        match message {
            WsMessage::Text("bad") => return Err(Error::new(ErrorKind::Decode, "bad message")),
            WsMessage::Text("ack") => out.subscribed(),
            WsMessage::Text(value) => out.emit(text(value)),
            WsMessage::Binary(_) => {}
        }
        Ok(())
    }

    fn on_command(&mut self, command: String, out: &mut Outbox<Event, String>) {
        if let Some(result) = command.strip_prefix("run:") {
            let result = result.to_owned();
            out.run(async move {
                sleep(SHORT).await;
                result
            });
        } else if let Some(value) = command.strip_prefix("emit:") {
            out.emit(text(value));
        } else {
            out.send_text(command);
        }
    }

    fn on_gap(&mut self, reason: GapReason, out: &mut Outbox<Event, String>) {
        out.emit(Event::Gap(reason));
    }

    fn on_tick(&mut self) -> BoxFuture<Result<(), Error>> {
        match self.tick {
            Tick::Hang => Box::pin(pending()),
            Tick::Fail => Box::pin(ready(Err(Error::new(ErrorKind::Network, "tick")))),
        }
    }
}

fn config() -> WsConfig {
    WsConfig {
        min_backoff: Duration::from_millis(10),
        ..WsConfig::default()
    }
}

async fn listen() -> (TcpListener, Probe) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address: SocketAddr = listener.local_addr().unwrap();
    let probe = Probe {
        url: format!("ws://{address}/"),
        failures: VecDeque::new(),
        tick: Tick::Hang,
        subscribed: Subscribed::Now,
    };
    (listener, probe)
}

/// Accepts a client and reads its subscription.
async fn accept(listener: &TcpListener) -> Socket {
    let (stream, _) = timeout(5 * SHORT, listener.accept())
        .await
        .expect("the client must connect")
        .unwrap();
    let mut socket = accept_async(stream).await.unwrap();
    assert_eq!(
        socket.next().await.unwrap().unwrap(),
        Message::text("subscribe")
    );
    socket
}

async fn next(events: &mut EventStream<Event>) -> Event {
    timeout(5 * SHORT, events.next())
        .await
        .expect("an event must arrive")
        .expect("the stream must go on")
        .unwrap()
}

#[tokio::test]
async fn subscribes_again_after_the_server_disconnects() {
    let (listener, probe) = listen().await;
    let (_handle, mut events) = spawn(probe, config());
    let mut socket = accept(&listener).await;
    socket.send(Message::text("one")).await.unwrap();
    assert_eq!(next(&mut events).await, text("one"));
    drop(socket);
    let mut socket = accept(&listener).await;
    socket.send(Message::text("two")).await.unwrap();
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Reconnected));
    assert_eq!(next(&mut events).await, text("two"));
}

#[tokio::test]
async fn handler_errors_cause_a_reconnect() {
    let (listener, probe) = listen().await;
    let (_handle, mut events) = spawn(probe, config());
    let mut socket = accept(&listener).await;
    socket.send(Message::text("bad")).await.unwrap();
    let _socket = accept(&listener).await;
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Reconnected));
}

#[tokio::test]
async fn a_dead_connection_is_replaced() {
    let (listener, probe) = listen().await;
    let config = WsConfig {
        ping_interval: SHORT / 3,
        idle_timeout: SHORT,
        ..config()
    };
    let (_handle, mut events) = spawn(probe, config);
    // Not reading means not answering pings.
    let _silent = accept(&listener).await;
    let _socket = accept(&listener).await;
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Reconnected));
}

#[tokio::test]
async fn a_quiet_but_healthy_connection_is_kept() {
    let (listener, probe) = listen().await;
    let config = WsConfig {
        ping_interval: SHORT / 3,
        idle_timeout: SHORT,
        ..config()
    };
    let (_handle, mut events) = spawn(probe, config);
    let mut socket = accept(&listener).await;
    // Reading answers pings.
    timeout(4 * SHORT, async { while socket.next().await.is_some() {} })
        .await
        .expect_err("the connection must stay open");
    socket.send(Message::text("late")).await.unwrap();
    assert_eq!(next(&mut events).await, text("late"));
}

/// Overflows a buffer of four and returns after the first four events.
async fn overflow(listener: &TcpListener, probe: Probe) -> (Socket, EventStream<Event>) {
    let config = WsConfig {
        buffer: 4,
        ..config()
    };
    let (_handle, mut events) = spawn(probe, config);
    let mut socket = accept(listener).await;
    for index in 0..10 {
        socket.send(Message::text(index.to_string())).await.unwrap();
    }
    sleep(SHORT).await;
    for index in 0..4 {
        assert_eq!(next(&mut events).await, text(&index.to_string()));
    }
    (socket, events)
}

#[tokio::test]
async fn a_slow_consumer_learns_about_lost_events() {
    let (listener, probe) = listen().await;
    let (mut socket, mut events) = overflow(&listener, probe).await;
    // Reported although the server sends nothing more.
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Lagged));
    socket.send(Message::text("fresh")).await.unwrap();
    assert_eq!(next(&mut events).await, text("fresh"));
}

#[tokio::test]
async fn lost_events_are_reported_while_disconnected() {
    let (listener, probe) = listen().await;
    let config = WsConfig {
        buffer: 4,
        ..config()
    };
    let (_handle, mut events) = spawn(probe, config);
    let mut socket = accept(&listener).await;
    for index in 0..10 {
        socket.send(Message::text(index.to_string())).await.unwrap();
    }
    sleep(SHORT).await;
    drop((listener, socket));
    sleep(SHORT).await;
    for index in 0..4 {
        assert_eq!(next(&mut events).await, text(&index.to_string()));
    }
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Lagged));
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
}

#[tokio::test]
async fn a_consumer_that_stays_slow_still_gets_mostly_messages() {
    let (listener, probe) = listen().await;
    let config = WsConfig {
        buffer: 64,
        ..config()
    };
    let (_handle, mut events) = spawn(probe, config);
    let mut socket = accept(&listener).await;
    tokio::spawn(async move {
        while socket.send(Message::text("x")).await.is_ok() {
            sleep(Duration::from_millis(1)).await;
        }
    });
    let (mut messages, mut gaps) = (0, 0);
    for _ in 0..300 {
        match next(&mut events).await {
            Event::Text(_) => messages += 1,
            Event::Gap(_) => gaps += 1,
        }
        sleep(Duration::from_millis(4)).await;
    }
    assert!(
        gaps > 0 && messages > gaps * 10,
        "{messages} messages, {gaps} gaps"
    );
}

#[tokio::test]
async fn an_outage_is_visible_while_it_lasts() {
    let (listener, probe) = listen().await;
    let (_handle, mut events) = spawn(probe, config());
    drop((accept(&listener).await, listener));
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
    // Failed attempts do not repeat it.
    assert!(timeout(SHORT, events.next()).await.is_err());
}

#[tokio::test]
async fn reconnected_waits_for_the_subscription() {
    let (listener, mut probe) = listen().await;
    probe.subscribed = Subscribed::Later;
    let (_handle, mut events) = spawn(probe, config());
    let mut socket = accept(&listener).await;
    socket.send(Message::text("ack")).await.unwrap();
    sleep(SHORT / 3).await;
    drop(socket);
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
    let mut socket = accept(&listener).await;
    assert!(timeout(SHORT, events.next()).await.is_err());
    socket.send(Message::text("ack")).await.unwrap();
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Reconnected));
}

#[tokio::test]
async fn background_results_come_back_as_commands() {
    let (listener, probe) = listen().await;
    let (handle, mut events) = spawn(probe, config());
    let mut socket = accept(&listener).await;
    handle.send("run:emit:done".into()).unwrap();
    socket.send(Message::text("meanwhile")).await.unwrap();
    assert_eq!(next(&mut events).await, text("meanwhile"));
    assert_eq!(next(&mut events).await, text("done"));
}

#[tokio::test]
async fn background_work_ends_with_its_connection() {
    let (listener, probe) = listen().await;
    let (handle, mut events) = spawn(probe, config());
    let socket = accept(&listener).await;
    handle.send("run:emit:stale".into()).unwrap();
    sleep(SHORT / 3).await;
    drop(socket);
    let _socket = accept(&listener).await;
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Reconnected));
    assert!(timeout(2 * SHORT, events.next()).await.is_err());
}

#[tokio::test]
async fn dropping_the_stream_disconnects() {
    let (listener, probe) = listen().await;
    let (handle, events) = spawn(probe, config());
    let mut socket = accept(&listener).await;
    drop(events);
    let end = timeout(5 * SHORT, socket.next()).await.unwrap();
    assert!(!matches!(end, Some(Ok(_))), "{end:?}");
    assert!(handle.send("late".into()).is_err());
}

#[tokio::test]
async fn rejected_credentials_end_the_stream() {
    let (_listener, mut probe) = listen().await;
    probe.failures.push_back(ErrorKind::Authentication);
    let (_handle, mut events) = spawn(probe, config());
    let error = events.next().await.unwrap().unwrap_err();
    assert_eq!(error.kind, ErrorKind::Authentication);
    assert!(events.next().await.is_none());
}

#[tokio::test]
async fn failures_before_the_first_connection_are_not_gaps() {
    let (listener, mut probe) = listen().await;
    probe.failures.push_back(ErrorKind::Network);
    let (_handle, mut events) = spawn(probe, config());
    let mut socket = accept(&listener).await;
    socket.send(Message::text("one")).await.unwrap();
    assert_eq!(next(&mut events).await, text("one"));
}

#[tokio::test]
async fn commands_reach_the_server_even_when_sent_early() {
    let (listener, probe) = listen().await;
    let (handle, _events) = spawn(probe, config());
    handle.send("early".into()).unwrap();
    let mut socket = accept(&listener).await;
    assert_eq!(
        socket.next().await.unwrap().unwrap(),
        Message::text("early")
    );
    handle.send("later".into()).unwrap();
    assert_eq!(
        socket.next().await.unwrap().unwrap(),
        Message::text("later")
    );
}

#[tokio::test]
async fn a_slow_tick_does_not_delay_messages() {
    let (listener, probe) = listen().await;
    let config = WsConfig {
        tick_interval: Some(Duration::from_millis(10)),
        ..config()
    };
    let (_handle, mut events) = spawn(probe, config);
    let mut socket = accept(&listener).await;
    sleep(SHORT / 3).await;
    socket.send(Message::text("one")).await.unwrap();
    assert_eq!(next(&mut events).await, text("one"));
}

#[tokio::test]
async fn a_failed_tick_causes_a_reconnect() {
    let (listener, mut probe) = listen().await;
    probe.tick = Tick::Fail;
    let config = WsConfig {
        tick_interval: Some(SHORT),
        ..config()
    };
    let (_handle, mut events) = spawn(probe, config);
    let _first = accept(&listener).await;
    let _second = accept(&listener).await;
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Disconnected));
    assert_eq!(next(&mut events).await, Event::Gap(GapReason::Reconnected));
}

/// Checks TLS and the real network. Run with `--ignored`.
#[tokio::test]
#[ignore = "needs internet access"]
async fn receives_public_binance_trades() {
    let (_listener, mut probe) = listen().await;
    probe.url = "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade".into();
    let (_handle, mut events) = spawn(probe, config());
    let received = timeout(Duration::from_secs(20), async {
        loop {
            match events.next().await.unwrap().unwrap() {
                Event::Text(value) if value.contains("aggTrade") => break value,
                _ => {}
            }
        }
    });
    assert!(received.await.unwrap().contains("BTCUSDT"));
}
