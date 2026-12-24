//! App keys.

use std::fmt;

use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};

/// App key pair. `Debug` shows neither part.
#[derive(Clone)]
pub struct Credentials {
    key: SecretString,
    secret: SecretString,
}

impl Credentials {
    /// Creates credentials from an app key and its secret.
    pub fn new(app_key: impl Into<String>, app_secret: impl Into<String>) -> Self {
        Self {
            key: SecretString::from(app_key.into()),
            secret: SecretString::from(app_secret.into()),
        }
    }

    /// Returns the secret text of the app key, for sending it.
    pub fn expose_key(&self) -> &str {
        self.key.expose_secret()
    }

    /// Returns the text of the app secret, for sending it.
    pub fn expose_secret(&self) -> &str {
        self.secret.expose_secret()
    }

    /// Returns a name for the app key that does not reveal it.
    pub fn fingerprint(&self) -> String {
        let digest = Sha256::digest(self.expose_key());
        digest[..8].iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials").finish_non_exhaustive()
    }
}
