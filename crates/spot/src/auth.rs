//! Optional key material. A public client never has access to these keys.
use crate::{Client, Config, Exchange, wire::*};
use cex_core::*;
use cex_runtime::{Charge, Limiter, Rule};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

/// Access and secret keys for one account. Both values are redacted in Debug.
#[derive(Clone, Debug)]
pub struct Credentials {
    pub(crate) key: SecretString,
    pub(crate) secret: SecretString,
}
impl Credentials {
    /// Creates credentials using the original, unencoded secret.
    pub fn new(key: impl Into<String>, secret: impl Into<String>) -> Self {
        Self {
            key: SecretString::from(key.into()),
            secret: SecretString::from(secret.into()),
        }
    }
}

pub(crate) struct Session {
    pub keys: Credentials,
    pub synced: tokio::sync::Mutex<Option<tokio::time::Instant>>,
    pub charge: Charge,
}

impl<E: Exchange, P> Client<E, P>
where
    Self: AccountRead,
{
    /// Enables signed account queries and trading. Only use a trusted REST URL.
    pub fn authenticated(config: Config, keys: Credentials) -> Result<Self, Error> {
        Self::authenticated_with_limiter(config, keys, Arc::new(Limiter::new()))
    }
    /// Shares both the public IP and private account budgets across clients.
    pub fn authenticated_with_limiter(
        config: Config,
        keys: Credentials,
        limiter: Arc<Limiter>,
    ) -> Result<Self, Error> {
        if keys.key.expose_secret().trim().is_empty()
            || keys.secret.expose_secret().trim().is_empty()
        {
            return Err(missing());
        }
        let mut client = Self::with_limiter(config, limiter.clone())?;
        let digest = Sha256::digest(keys.key.expose_secret());
        let scope: Arc<str> = format!(
            "{}:private:{:x}",
            E::ID,
            u128::from_be_bytes(digest[..16].try_into().unwrap())
        )
        .into();
        limiter.set_rule(
            scope.clone(),
            Rule {
                limit: 6,
                window: Duration::from_secs(1),
                reserve: 2,
            },
        );
        client.auth = Some(Arc::new(Session {
            keys,
            synced: tokio::sync::Mutex::new(None),
            charge: Charge::new(scope, 1),
        }));
        Ok(client)
    }

    pub(crate) fn scope(&self) -> Result<&str, Error> {
        Ok(self.session()?.charge.key())
    }

    pub(crate) fn reference(&self, id: &InstrumentId, number: &str) -> Result<OrderRef, Error> {
        if !safe_id(number) {
            return Err(invalid());
        }
        Ok(OrderRef {
            instrument: id.clone(),
            order_id: OrderId::new(number),
            routing: Some(self.scope()?.into()),
        })
    }
    pub(crate) fn verify(&self, order: &OrderRef) -> Result<(), Error> {
        self.validate(&order.instrument, 1)?;
        if !safe_id(order.order_id.as_str()) || order.routing.as_deref() != Some(self.scope()?) {
            return Err(validation());
        }
        Ok(())
    }

    pub(crate) fn session(&self) -> Result<&Session, Error> {
        self.auth.as_deref().ok_or_else(missing)
    }
}

fn missing() -> Error {
    Error::new(ErrorKind::Authentication, "spot credentials required")
}

pub(crate) fn validation() -> Error {
    Error::new(
        ErrorKind::Validation,
        "invalid spot order, reference or account",
    )
}
pub(crate) fn safe_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}
pub(crate) fn action(r: &OrderRequest<()>) -> TicketAction {
    TicketAction::Place {
        side: r.side,
        kind: r.kind,
        qty: r.qty,
        venue_kind: None,
    }
}
pub(crate) fn effect(side: Side) -> PositionEffect {
    match side {
        Side::Buy => PositionEffect::Open,
        Side::Sell => PositionEffect::Reduce,
    }
}

pub(crate) fn balances(v: &Value, currency: &str, free: &str) -> Result<Vec<Balance>, Error> {
    let mut assets = std::collections::HashSet::new();
    rows(v)?
        .iter()
        .map(|a| {
            let asset = text(&a[currency])?;
            let available: Money = num(&a[free])?;
            let locked: Money = num(&a["locked"])?;
            if !assets.insert(asset) || available < Money::ZERO || locked < Money::ZERO {
                return Err(invalid());
            }
            let total = Money::new(
                available
                    .get()
                    .checked_add(locked.get())
                    .ok_or_else(invalid)?,
            );
            Ok(Balance {
                asset: asset.into(),
                total,
                available,
            })
        })
        .collect()
}
