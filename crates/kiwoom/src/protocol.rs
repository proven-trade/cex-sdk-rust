//! Real-time messages.

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::time::Duration;

use cex_core::{Error, ErrorKind, InstrumentId, MarketEvent, Order, OrderRef};
use cex_krx::Token;
use cex_krx::hub::{Action, Actions, Protocol, Request, Subject, Topic};
use cex_krx::token::{self, Issuer};
use cex_runtime::Priority;
use cex_runtime::ws::WsTarget;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::client::Kiwoom;
use crate::error::{concerns_token, refusal};
use crate::stream::{BOOK, BookValues, NOTICES, NoticeValues, TRADES, TradeValues};

const PATH: &str = "/api/dostk/websocket";
/// Most products of one connection.
const MAX_PRODUCTS: usize = 200;
/// All registrations share one group, so that they can be removed one by one.
const GROUP: &str = "1";

#[derive(Deserialize)]
struct Message<'a> {
    #[serde(borrow)]
    trnm: Cow<'a, str>,
    return_code: Option<Value>,
    #[serde(borrow, default)]
    return_msg: Option<Cow<'a, str>>,
    /// Answers can have it as well, in another form.
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Data<'a> {
    #[serde(rename = "type", borrow)]
    id: Cow<'a, str>,
    #[serde(borrow, default)]
    item: Cow<'a, str>,
    #[serde(borrow)]
    values: &'a RawValue,
}

/// A request that waits for its answer.
struct Pending {
    request: Request,
    /// Topics that still matter.
    topics: Vec<Topic>,
    /// How many topics were sent.
    size: usize,
    at: Instant,
}

pub(crate) struct Messages {
    client: Kiwoom,
    token: Option<Token>,
    /// Answers do not say what they are about, so there is one request at a
    /// time.
    pending: Option<Pending>,
    queue: VecDeque<(Request, Vec<Topic>)>,
}

/// Describes topics as the venue expects it, by function.
fn groups(topics: &[Topic]) -> Vec<Value> {
    let functions = [TRADES, BOOK, NOTICES].into_iter();
    let group = |id: &str| {
        let items = topics.iter().filter(|topic| topic.id == id);
        let items: Vec<_> = items.map(|topic| topic.key.as_str()).collect();
        (!items.is_empty()).then(|| json!({"item": items, "type": [id]}))
    };
    functions.filter_map(group).collect()
}

impl Messages {
    pub(crate) fn new(client: Kiwoom) -> Self {
        Self {
            client,
            token: None,
            pending: None,
            queue: VecDeque::new(),
        }
    }

    /// Sends the next request unless one is waiting for its answer.
    fn advance(&mut self, actions: &mut Actions) {
        if self.pending.is_some() {
            return;
        }
        let Some((request, topics)) = self.queue.pop_front() else {
            return;
        };
        let mut message = json!({"grp_no": GROUP, "data": groups(&topics)});
        match request {
            Request::Register => {
                message["trnm"] = "REG".into();
                // Keeps what is registered already.
                message["refresh"] = "1".into();
            }
            Request::Remove => message["trnm"] = "REMOVE".into(),
        }
        actions.push_back(Action::Send(message.to_string()));
        self.pending = Some(Pending {
            request,
            size: topics.len(),
            at: Instant::now(),
            topics,
        });
    }

    fn logged_in(&self, error: Option<Error>, actions: &mut Actions) -> Result<(), Error> {
        let Some(error) = error else {
            actions.push_back(Action::Ready);
            return Ok(());
        };
        if !concerns_token(&error) {
            return Err(error);
        }
        if let Some(token) = &self.token {
            self.client.tokens().reject(token);
        }
        // A new connection gets another token.
        let code = error.venue_code.unwrap_or_default();
        Err(Error::new(ErrorKind::Unavailable, error.message).with_venue_code(code))
    }

    fn answered(&mut self, request: Request, error: Option<Error>, actions: &mut Actions) {
        let Some(pending) = self.pending.take_if(|pending| pending.request == request) else {
            tracing::warn!("the venue answered a request that was not made");
            return;
        };
        match (request, error) {
            // Not successful if the topic had never been registered.
            (Request::Remove, _) => {}
            (Request::Register, None) => {
                let confirmed = pending.topics.into_iter();
                actions.extend(confirmed.map(|topic| Action::Confirmed(topic.id, topic.key)));
            }
            // One bad topic can spoil the whole request.
            (Request::Register, Some(_)) if pending.size > 1 => {
                for topic in pending.topics.into_iter().rev() {
                    self.queue.push_front((Request::Register, vec![topic]));
                }
            }
            (Request::Register, Some(error)) => {
                let refused = pending.topics.into_iter();
                actions.extend(
                    refused.map(|topic| Action::Refused(topic.id, Some(topic.key), error.clone())),
                );
            }
        }
        self.advance(actions);
    }

    fn data(&self, data: Option<&RawValue>, actions: &mut Actions) {
        let entries = data.and_then(|data| serde_json::from_str::<Vec<&RawValue>>(data.get()).ok());
        let Some(entries) = entries else {
            actions.push_back(Action::Garbage(None));
            return;
        };
        for entry in entries {
            let Ok(entry) = serde_json::from_str::<Data<'_>>(entry.get()) else {
                actions.push_back(Action::Garbage(None));
                continue;
            };
            let (action, subject) = match &*entry.id {
                TRADES => (self.trade(&entry), Subject::Market),
                BOOK => (self.book(&entry), Subject::Market),
                NOTICES => (self.notice(&entry), Subject::Orders),
                _ => continue,
            };
            actions.push_back(action.unwrap_or(Action::Garbage(Some(subject))));
        }
    }

    fn instrument(&self, code: &str) -> InstrumentId {
        InstrumentId::new(self.client.inner.venue.clone(), code)
    }

    fn trade(&self, data: &Data<'_>) -> Option<Action> {
        let values: TradeValues<'_> = serde_json::from_str(data.values.get()).ok()?;
        let trade = values.read(self.instrument(&data.item), self.client.today())?;
        let event = MarketEvent::Trade(trade);
        Some(Action::Market(TRADES, data.item.to_string(), event))
    }

    fn book(&self, data: &Data<'_>) -> Option<Action> {
        let values: BookValues<'_> = serde_json::from_str(data.values.get()).ok()?;
        let book = values.read(self.instrument(&data.item), self.client.today())?;
        let event = MarketEvent::Book(book);
        Some(Action::Market(BOOK, data.item.to_string(), event))
    }

    fn notice(&self, data: &Data<'_>) -> Option<Action> {
        let values: NoticeValues = serde_json::from_str(data.values.get()).ok()?;
        values.read(&self.client).map(Action::Notice)
    }
}

impl Protocol for Messages {
    type Client = Kiwoom;

    fn client(&self) -> &Kiwoom {
        &self.client
    }

    async fn look_up(client: &Kiwoom, order: &OrderRef) -> Result<Order, Error> {
        client.fetch_order(order, Priority::Query).await
    }

    fn is_stuck(&self, patience: Duration) -> bool {
        let pending = self.pending.as_ref();
        pending.is_some_and(|pending| pending.at.elapsed() >= patience)
    }

    fn check(topics: &HashSet<Topic>) -> Result<(), Error> {
        let products = topics.iter().filter(|topic| topic.id != NOTICES);
        let products: HashSet<_> = products.map(|topic| &topic.key).collect();
        if products.len() <= MAX_PRODUCTS {
            return Ok(());
        }
        let message = "Kiwoom allows 200 real-time products per account";
        Err(Error::new(ErrorKind::Validation, message))
    }

    async fn target(&mut self) -> Result<WsTarget, Error> {
        let token = token::current(&self.client, self.client.deadline()).await?;
        self.token = Some(token);
        let base = &self.client.inner.config.endpoints.stream;
        Ok(WsTarget::new(format!("{base}{PATH}")))
    }

    fn open(&mut self, actions: &mut Actions) {
        self.pending = None;
        self.queue.clear();
        let token = self.token.as_ref().map(Token::expose);
        let message = json!({"trnm": "LOGIN", "token": token});
        actions.push_back(Action::Send(message.to_string()));
    }

    fn request(&mut self, request: Request, topics: Vec<Topic>, actions: &mut Actions) {
        if request == Request::Remove {
            // Answers to earlier requests must not confirm later ones.
            if let Some(pending) = &mut self.pending {
                pending.topics.retain(|topic| !topics.contains(topic));
            }
            for (_, queued) in &mut self.queue {
                queued.retain(|topic| !topics.contains(topic));
            }
            self.queue.retain(|(_, queued)| !queued.is_empty());
        }
        self.queue.push_back((request, topics));
        self.advance(actions);
    }

    fn read(&mut self, text: &str, actions: &mut Actions) -> Result<(), Error> {
        let Ok(message) = serde_json::from_str::<Message<'_>>(text) else {
            actions.push_back(Action::Garbage(None));
            return Ok(());
        };
        let error = || {
            let code = message.return_code.as_ref();
            refusal(code, message.return_msg.as_deref(), 200)
        };
        match &*message.trnm {
            "REAL" => self.data(message.data, actions),
            // The venue wants it back unchanged.
            "PING" => actions.push_back(Action::Send(text.to_owned())),
            "LOGIN" => return self.logged_in(error(), actions),
            "REG" => self.answered(Request::Register, error(), actions),
            "REMOVE" => self.answered(Request::Remove, error(), actions),
            name => tracing::warn!(name, "skipped a real-time message of an unknown kind"),
        }
        Ok(())
    }
}
