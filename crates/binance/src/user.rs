//! Order event stream.

use std::convert::Infallible;
use std::time::Duration;

use cex_core::{
    Error, ErrorKind, EventStream, Fill, GapReason, OrderEvent, OrderEvents, Price, Qty, Timestamp,
};
use cex_runtime::ws::{BoxFuture, Outbox, Subscribed, WsConfig, WsHandler, WsMessage, WsTarget};
use serde::Deserialize;
use tokio::time::sleep;

use crate::client::Usdm;
use crate::error::decode;
use crate::private::Method;
use crate::stream::read;
use crate::trade::{OrderWire, SideWire};
use cex_runtime::Query;

const LISTEN_KEY: &str = "/fapi/v1/listenKey";
/// Listen keys expire after 60 minutes unless they are extended.
const EXTEND_INTERVAL: Duration = Duration::from_secs(30 * 60);
const EXTEND_PAUSE: Duration = Duration::from_secs(60);
/// Together these take less than the remaining 30 minutes.
const EXTEND_ATTEMPTS: u32 = 20;

impl OrderEvents for Usdm {
    /// Conditional orders appear once they have triggered.
    async fn order_events(&self) -> Result<EventStream<OrderEvent>, Error> {
        self.credentials()?;
        let handler = UserHandler {
            client: self.clone(),
            key: String::new(),
        };
        let config = WsConfig {
            tick_interval: Some(EXTEND_INTERVAL),
            ..self.ws_config()
        };
        self.open(handler, config).await
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListenKey {
    listen_key: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Extended {
    listen_key: Option<String>,
}

impl Usdm {
    async fn listen_key(&self) -> Result<String, Error> {
        let key: ListenKey = decode(&self.keyed(Method::Post, LISTEN_KEY).await?)?;
        Ok(key.listen_key)
    }

    /// Extends a listen key, trying again after `pause` while it is still valid.
    async fn extend_listen_key(&self, key: &str, pause: Duration) -> Result<(), Error> {
        for attempt in 1.. {
            let result = self.keyed(Method::Put, LISTEN_KEY).await;
            match result.and_then(|body| decode::<Extended>(&body)) {
                Ok(Extended {
                    listen_key: Some(other),
                }) if other != key => {
                    let message = "another listen key has replaced this one";
                    return Err(Error::new(ErrorKind::Unavailable, message));
                }
                Ok(_) => return Ok(()),
                Err(error) => {
                    let gone = matches!(
                        error.kind,
                        ErrorKind::NotFound | ErrorKind::Authentication | ErrorKind::Permission
                    );
                    if gone || attempt == EXTEND_ATTEMPTS {
                        return Err(error);
                    }
                    tracing::warn!(%error, "could not extend the listen key, trying again");
                }
            }
            sleep(pause).await;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Tag {
    #[serde(rename = "e")]
    event: String,
}

#[derive(Deserialize)]
struct OrderMessage {
    #[serde(rename = "o")]
    order: UpdateWire,
}

#[derive(Deserialize)]
struct UpdateWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    client_order_id: String,
    #[serde(rename = "S")]
    side: SideWire,
    #[serde(rename = "o")]
    kind: String,
    #[serde(rename = "f")]
    time_in_force: String,
    #[serde(rename = "q")]
    qty: Qty,
    #[serde(rename = "p")]
    price: Price,
    #[serde(rename = "ap")]
    average_price: Option<Price>,
    #[serde(rename = "x")]
    execution: String,
    #[serde(rename = "X")]
    status: String,
    #[serde(rename = "i")]
    order_id: i64,
    #[serde(rename = "l")]
    last_qty: Qty,
    #[serde(rename = "L")]
    last_price: Price,
    #[serde(rename = "z")]
    filled: Qty,
    #[serde(rename = "T")]
    time: i64,
    #[serde(rename = "t")]
    trade_id: i64,
    #[serde(rename = "R", default)]
    reduce_only: bool,
    #[serde(rename = "cp", default)]
    close_position: bool,
    #[serde(rename = "ps")]
    position_side: String,
}

struct UserHandler {
    client: Usdm,
    /// The listen key of the current connection.
    key: String,
}

impl UserHandler {
    fn report(&self, wire: UpdateWire, out: &mut Outbox<OrderEvent, Infallible>) {
        // Liquidations are reported as CALCULATED.
        let traded = matches!(wire.execution.as_str(), "TRADE" | "CALCULATED");
        let fill = (traded && wire.last_qty > Qty::ZERO).then(|| Fill {
            order: self.client.reference(wire.symbol.clone(), wire.order_id),
            id: (wire.trade_id > 0).then(|| wire.trade_id.to_string()),
            side: wire.side.into(),
            price: wire.last_price,
            qty: wire.last_qty,
            cumulative: Some(wire.filled),
            time: Timestamp(wire.time),
        });
        let order = OrderWire {
            order_id: wire.order_id,
            symbol: wire.symbol,
            status: wire.status,
            client_order_id: wire.client_order_id,
            side: wire.side,
            kind: wire.kind,
            time_in_force: wire.time_in_force,
            price: wire.price,
            avg_price: wire.average_price,
            orig_qty: wire.qty,
            executed_qty: wire.filled,
            reduce_only: wire.reduce_only,
            close_position: wire.close_position,
            position_side: wire.position_side,
            // Other events carry only their own time.
            time: (wire.execution == "NEW").then_some(wire.time),
        };
        out.emit(OrderEvent::Update(self.client.order_from(order)));
        if let Some(fill) = fill {
            out.emit(OrderEvent::Fill(fill));
        }
    }
}

impl WsHandler for UserHandler {
    type Event = OrderEvent;
    type Command = Infallible;

    async fn target(&mut self) -> Result<WsTarget, Error> {
        self.key = self.client.listen_key().await?;
        let query = Query::new()
            .with("listenKey", &self.key)
            .with("events", "ORDER_TRADE_UPDATE");
        let base = &self.client.inner.config.endpoints.private_ws;
        Ok(WsTarget::new(query.url(base, "")))
    }

    fn on_open(&mut self, _: &mut Outbox<OrderEvent, Infallible>) -> Subscribed {
        Subscribed::Now
    }

    fn on_message(
        &mut self,
        message: WsMessage<'_>,
        out: &mut Outbox<OrderEvent, Infallible>,
    ) -> Result<(), Error> {
        let result = read::<Tag>(message).and_then(|tag| match tag.event.as_str() {
            "ORDER_TRADE_UPDATE" => read::<OrderMessage>(message).map(Some),
            "listenKeyExpired" => {
                let message = "the listen key has expired";
                Err(Error::new(ErrorKind::Unavailable, message))
            }
            _ => Ok(None),
        });
        match result {
            Ok(Some(message)) => self.report(message.order, out),
            Ok(None) => {}
            Err(error) if error.kind == ErrorKind::Decode => {
                tracing::warn!(%error, "skipped an account message");
                out.emit(OrderEvent::Gap(GapReason::Undecodable));
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    fn on_command(&mut self, command: Infallible, _: &mut Outbox<OrderEvent, Infallible>) {
        match command {}
    }

    fn on_gap(&mut self, reason: GapReason, out: &mut Outbox<OrderEvent, Infallible>) {
        out.emit(OrderEvent::Gap(reason));
    }

    /// Extends the listen key. A failure causes a reconnect with a new one.
    fn on_tick(&mut self) -> BoxFuture<Result<(), Error>> {
        let (client, key) = (self.client.clone(), self.key.clone());
        Box::pin(async move { client.extend_listen_key(&key, EXTEND_PAUSE).await })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cex_testkit::mock::{MockServer, Reply};

    use super::*;
    use crate::{Config, Credentials, Environment};

    /// Extends the key `mine`. The first `failures` responses are errors.
    async fn extend(
        failures: usize,
        status: u16,
        body: &'static str,
    ) -> (usize, Result<(), Error>) {
        let calls = AtomicUsize::new(0);
        let server = MockServer::start(move |_| {
            if calls.fetch_add(1, Ordering::Relaxed) < failures {
                return Reply::new(429, "slow down");
            }
            Reply::new(status, body)
        })
        .await;
        let mut config = Config::new(Environment::Testnet);
        config.endpoints.rest = server.url();
        config.credentials = Some(Credentials::new("main", "key", "secret"));
        let client = Usdm::new(config).unwrap();
        let result = client
            .extend_listen_key("mine", Duration::from_millis(1))
            .await;
        (server.requests_to("PUT", LISTEN_KEY).len(), result)
    }

    #[tokio::test]
    async fn extends_the_key() {
        // Official clients treat the key in the response as optional.
        for body in [r#"{"listenKey":"mine"}"#, "{}"] {
            assert_eq!(extend(0, 200, body).await, (1, Ok(())));
        }
    }

    #[tokio::test]
    async fn keeps_trying_while_the_key_is_valid() {
        assert_eq!(extend(3, 200, "{}").await, (4, Ok(())));
        let (calls, result) = extend(usize::MAX, 200, "{}").await;
        assert_eq!(calls, EXTEND_ATTEMPTS as usize);
        assert_eq!(result.unwrap_err().kind, ErrorKind::RateLimited);
    }

    /// These errors must not be final, so that the session reconnects.
    #[tokio::test]
    async fn gives_up_at_once_when_the_key_is_gone() {
        let gone = r#"{"code":-1125,"msg":"This listenKey does not exist."}"#;
        for (status, body, kind) in [
            (200, r#"{"listenKey":"other"}"#, ErrorKind::Unavailable),
            (400, gone, ErrorKind::NotFound),
        ] {
            let (calls, result) = extend(0, status, body).await;
            assert_eq!((calls, result.unwrap_err().kind), (1, kind));
        }
    }
}
