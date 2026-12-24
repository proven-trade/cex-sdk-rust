//! Optional key material. A public client never has access to these keys.
use crate::{Client, Config, won::Krw};
use cex_core::{Error, ErrorKind};
use cex_runtime::{Charge, Limiter, Rule};
use secrecy::{ExposeSecret, SecretString};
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
    pub charge: Charge,
}

impl<E: Krw> Client<E> {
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
            charge: Charge::new(scope, 1),
        }));
        Ok(client)
    }

    pub(crate) fn session(&self) -> Result<&Session, Error> {
        self.auth.as_deref().ok_or_else(missing)
    }
}

fn missing() -> Error {
    Error::new(ErrorKind::Authentication, "spot credentials required")
}
