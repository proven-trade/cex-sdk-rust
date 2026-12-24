//! Real-time messages.

use std::collections::HashSet;

use cex_core::{Error, ErrorKind, InstrumentId, MarketEvent, Order, OrderRef};
use cex_krx::hub::{Action, Actions, Protocol, Request, Subject, Topic};
use cex_krx::wire::decode;
use cex_runtime::ws::WsTarget;
use cex_runtime::{Charge, Priority, Request as HttpRequest};
use serde::Deserialize;
use serde_json::json;

use crate::client::{Kis, remaining};
use crate::error::from_response;
use crate::notice::{Cipher, NOTICES, NOTICES_PAPER, Notice};
use crate::stream::{BOOK, TRADES, read_book, read_trade};

/// Most registrations of one connection.
const MAX_TOPICS: usize = 41;

impl Kis {
    /// Fetches the key that opens a connection.
    async fn approval(&self) -> Result<String, Error> {
        #[derive(Deserialize)]
        struct Approval {
            approval_key: String,
        }
        let config = &self.inner.config;
        let body = json!({
            "grant_type": "client_credentials",
            "appkey": config.credentials.expose_key(),
            "secretkey": config.credentials.expose_secret(),
        })
        .to_string();
        let url = format!("{}/oauth2/Approval", config.endpoints.rest);
        let build = || {
            let request = HttpRequest::post(url.clone()).body(body.clone());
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

/// Returns the function with this identifier.
fn function(id: &str) -> Option<&'static str> {
    [TRADES, BOOK, NOTICES, NOTICES_PAPER]
        .into_iter()
        .find(|function| *function == id)
}

fn is_notice(id: &str) -> bool {
    [NOTICES, NOTICES_PAPER].contains(&id)
}

pub(crate) struct Messages {
    client: Kis,
    approval: String,
    /// Key of the order notices.
    cipher: Option<Cipher>,
    /// User whose notices were requested, while their key is still missing.
    wants_key: Option<String>,
}

impl Messages {
    pub(crate) fn new(client: Kis) -> Self {
        Self {
            client,
            approval: String::new(),
            cipher: None,
            wants_key: None,
        }
    }

    fn control(&mut self, text: &str, actions: &mut Actions) -> Result<(), Error> {
        let Ok(control) = serde_json::from_str::<Control>(text) else {
            actions.push_back(Action::Garbage(None));
            return Ok(());
        };
        if control.header.tr_id == "PINGPONG" {
            // The official samples answer with a pong frame.
            actions.push_back(Action::Pong(text.to_owned()));
            return Ok(());
        }
        let Some(body) = control.body else {
            return Ok(());
        };
        let key = control.header.tr_key.unwrap_or_default();
        match body.msg_cd.as_str() {
            // An earlier request to end a registration, successful or not.
            "OPSP0001" | "OPSP0003" => {}
            // The approval is invalid, or another session of the app key is
            // still open. A new connection can solve both.
            code @ ("OPSP0011" | "OPSP8996") => {
                return Err(Error::new(ErrorKind::Unavailable, body.msg1).with_venue_code(code));
            }
            code => {
                let Some(id) = function(&control.header.tr_id) else {
                    tracing::warn!(code, "the venue answered about an unknown function");
                    return Ok(());
                };
                if body.rt_cd == "0" || code == "OPSP0002" {
                    self.confirmed(id, key, body.output, actions);
                } else {
                    let error = Error::new(ErrorKind::Venue, body.msg1).with_venue_code(code);
                    // Some errors do not say which key they are about.
                    let key = Some(key).filter(|key| !key.is_empty());
                    actions.push_back(Action::Refused(id, key, error));
                }
            }
        }
        Ok(())
    }

    fn confirmed(
        &mut self,
        id: &'static str,
        key: String,
        cipher: Option<Cipher>,
        actions: &mut Actions,
    ) {
        // The connection is not protected, so only the answer to an open
        // request may bring a key.
        if is_notice(id) && self.wants_key.as_ref() == Some(&key) {
            // A repeated registration can come without the key.
            let new = cipher.filter(Cipher::is_usable);
            self.cipher = new.or(self.cipher.take());
            if self.cipher.is_some() {
                self.wants_key = None;
            }
        }
        // Without the key the notices cannot be read. The time limit ends the
        // wait.
        if !(is_notice(id) && self.wants_key.is_some()) {
            actions.push_back(Action::Confirmed(id, key));
        }
    }

    /// Reads `encrypted|function|count|fields`.
    fn data(&self, text: &str, actions: &mut Actions) {
        let mut parts = text.splitn(4, '|');
        let (Some(encrypted), Some(id), Some(count), Some(content)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            actions.push_back(Action::Garbage(None));
            return;
        };
        let Some(id) = function(id) else {
            return;
        };
        let encrypted = encrypted == "1";
        if self
            .records(encrypted, id, count, content, actions)
            .is_none()
        {
            let subject = match is_notice(id) {
                true => Subject::Orders,
                false => Subject::Market,
            };
            actions.push_back(Action::Garbage(Some(subject)));
        }
    }

    fn records(
        &self,
        encrypted: bool,
        id: &'static str,
        count: &str,
        content: &str,
        actions: &mut Actions,
    ) -> Option<()> {
        // The connection is not protected, so the message itself does not
        // decide whether it has to be encrypted.
        if is_notice(id) && !encrypted {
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
            match is_notice(id) {
                true => self.notice(record, actions)?,
                false => self.market_record(id, record, actions)?,
            }
        }
        Some(())
    }

    fn market_record(
        &self,
        id: &'static str,
        record: &[&str],
        actions: &mut Actions,
    ) -> Option<()> {
        let code = *record.first()?;
        let instrument = InstrumentId::new(self.client.inner.venue.clone(), code);
        let event = match id {
            TRADES => MarketEvent::Trade(read_trade(instrument, record)?),
            _ => MarketEvent::Book(read_book(instrument, self.client.today(), record)?),
        };
        actions.push_back(Action::Market(id, code.to_owned(), event));
        Some(())
    }

    fn notice(&self, record: &[&str], actions: &mut Actions) -> Option<()> {
        let notice = Notice::read(self.client.today(), record)?;
        // One user can have several accounts.
        if notice.concerns(self.client.account().ok()?) {
            actions.push_back(Action::Notice(notice.translate(&self.client)));
        }
        Some(())
    }
}

impl Protocol for Messages {
    type Client = Kis;

    fn client(&self) -> &Kis {
        &self.client
    }

    async fn look_up(client: &Kis, order: &OrderRef) -> Result<Order, Error> {
        client.fetch_order(order, Priority::Query).await
    }

    fn check(topics: &HashSet<Topic>) -> Result<(), Error> {
        if topics.len() <= MAX_TOPICS {
            return Ok(());
        }
        let message = "KIS allows 41 real-time registrations per app key";
        Err(Error::new(ErrorKind::Validation, message))
    }

    async fn target(&mut self) -> Result<WsTarget, Error> {
        self.approval = self.client.approval().await?;
        let base = &self.client.inner.config.endpoints.stream;
        Ok(WsTarget::new(format!("{base}/tryitout")))
    }

    fn open(&mut self, actions: &mut Actions) {
        self.cipher = None;
        self.wants_key = None;
        actions.push_back(Action::Ready);
    }

    fn request(&mut self, request: Request, topics: Vec<Topic>, actions: &mut Actions) {
        let kind = match request {
            Request::Register => "1",
            Request::Remove => "2",
        };
        for topic in topics {
            if is_notice(topic.id) {
                self.wants_key = (request == Request::Register).then(|| topic.key.clone());
            }
            let message = json!({
                "header": {
                    "approval_key": self.approval,
                    "custtype": "P",
                    "tr_type": kind,
                    "content-type": "utf-8",
                },
                "body": {"input": {"tr_id": topic.id, "tr_key": topic.key}},
            });
            actions.push_back(Action::Send(message.to_string()));
        }
    }

    fn read(&mut self, text: &str, actions: &mut Actions) -> Result<(), Error> {
        if text.starts_with(['0', '1']) {
            self.data(text, actions);
            return Ok(());
        }
        self.control(text, actions)
    }
}
