//! Access tokens.

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind as IoErrorKind, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cex_core::{Error, ErrorKind, Timestamp};
use cex_runtime::{Charge, Priority, Request};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, timeout};

use crate::client::{Kis, remaining};
use crate::error;
use crate::time::Date;

/// A token is replaced this many milliseconds before it expires.
const RENEWAL: i64 = 60 * 60 * 1000;
/// The venue issues one token per minute.
const ISSUE_INTERVAL: Duration = Duration::from_secs(60);

/// Access token. `Debug` shows only when it expires.
#[derive(Clone)]
pub struct Token {
    value: SecretString,
    expires: Timestamp,
}

impl Token {
    /// Restores a token.
    pub fn new(value: impl Into<String>, expires: Timestamp) -> Self {
        Self {
            value: SecretString::from(value.into()),
            expires,
        }
    }

    /// Returns the secret text, for storing it.
    pub fn expose(&self) -> &str {
        self.value.expose_secret()
    }

    /// Returns when the token expires.
    pub fn expires(&self) -> Timestamp {
        self.expires
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Token")
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

/// Keeps tokens between runs. Calls block briefly and are rare.
///
/// The names contain the environment and a hash of the app key.
pub trait TokenStore: Send + Sync {
    /// Returns the token saved under a name.
    ///
    /// # Errors
    ///
    /// Fails when it cannot be read. The client then requests a new token.
    fn load(&self, name: &str) -> Result<Option<Token>, Error>;

    /// Saves a token, replacing an earlier one.
    ///
    /// # Errors
    ///
    /// Fails when it cannot be written. The client goes on with the token.
    fn save(&self, name: &str, token: &Token) -> Result<(), Error>;
}

/// Keeps tokens in memory.
#[derive(Debug, Default)]
pub struct MemoryStore(Mutex<HashMap<String, Token>>);

impl TokenStore for MemoryStore {
    fn load(&self, name: &str) -> Result<Option<Token>, Error> {
        Ok(lock(&self.0).get(name).cloned())
    }

    fn save(&self, name: &str, token: &Token) -> Result<(), Error> {
        lock(&self.0).insert(name.into(), token.clone());
        Ok(())
    }
}

/// Keeps tokens as unencrypted files that only the current user can read. On
/// systems other than Unix, the permissions of the directory apply.
#[derive(Clone, Debug)]
pub struct FileStore {
    directory: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    token: String,
    expires: i64,
}

impl FileStore {
    /// Creates a store in a directory, which is created when needed.
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    fn write(&self, name: &str, text: &[u8]) -> io::Result<()> {
        fs::create_dir_all(&self.directory)?;
        // Other processes must never see half a file.
        let unique = format!("{name}.{:016x}.tmp", fastrand::u64(..));
        let temporary = self.directory.join(unique);
        let result = private_file(&temporary)
            .and_then(|mut file| file.write_all(text))
            .and_then(|()| fs::rename(&temporary, self.path(name)));
        if result.is_err() {
            // The original error is the interesting one.
            let _ = fs::remove_file(&temporary);
        }
        result
    }

    fn path(&self, name: &str) -> PathBuf {
        self.directory.join(format!("{name}.json"))
    }
}

fn private_file(path: &std::path::Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

impl TokenStore for FileStore {
    fn load(&self, name: &str) -> Result<Option<Token>, Error> {
        let text = match fs::read(self.path(name)) {
            Ok(text) => text,
            Err(error) if error.kind() == IoErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(storage(&error)),
        };
        let stored: Stored = error::decode(&text)?;
        Ok(Some(Token::new(stored.token, Timestamp(stored.expires))))
    }

    fn save(&self, name: &str, token: &Token) -> Result<(), Error> {
        let stored = Stored {
            token: token.expose().into(),
            expires: token.expires.0,
        };
        let text = serde_json::to_vec(&stored).expect("strings and numbers are valid JSON");
        self.write(name, &text).map_err(|error| storage(&error))
    }
}

fn storage(error: &io::Error) -> Error {
    let message = format!("the token file cannot be used: {error}");
    Error::new(ErrorKind::Unavailable, message)
}

/// Token of one client.
pub(crate) struct Tokens {
    name: String,
    /// Rate limit of issuing.
    issues: Arc<str>,
    /// Held while a token is being replaced.
    replacing: Arc<tokio::sync::Mutex<()>>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    current: Option<Token>,
    /// Last token that the venue refused. It may still be in the store.
    rejected: Option<Token>,
    issued: Option<Instant>,
    /// Finished attempts, and when and how the last one failed.
    attempts: u64,
    failure: Option<(Instant, Error)>,
}

impl Tokens {
    pub(crate) fn new(name: String, issues: Arc<str>) -> Self {
        Self {
            name,
            issues,
            replacing: Arc::default(),
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }
}

/// Reads `YYYY-MM-DD HH:MM:SS`.
fn korean_time(text: &str) -> Option<Timestamp> {
    let (date, time) = text.trim().split_once(' ')?;
    Date::parse(&date.replace('-', ""))?.time(&time.replace(':', ""))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Kis {
    /// Returns a valid token, replacing the current one when necessary.
    pub(crate) async fn token(&self, deadline: Instant) -> Result<Token, Error> {
        let seen = {
            let state = self.inner.tokens.state();
            if let Some(token) = self.usable(&state, 0) {
                if self.usable(&state, RENEWAL).is_none() {
                    self.replace_in_background(&state);
                }
                return Ok(token);
            }
            state.attempts
        };
        let attempt = async {
            let replacing = self.inner.tokens.replacing.clone().lock_owned().await;
            {
                let state = self.inner.tokens.state();
                if let Some(token) = self.usable(&state, 0) {
                    return Ok(token);
                }
                if let (true, Some((_, error))) = (state.attempts != seen, &state.failure) {
                    // Somebody else has just tried.
                    return Err(error.clone());
                }
            }
            // Continues when this caller gives up. The venue would refuse
            // another token for a minute if this one were lost.
            let client = self.clone();
            let issuing = tokio::spawn(async move {
                let _replacing = replacing;
                let limit = client.inner.config.timeout;
                client.replace_token(0, limit).await
            });
            issuing.await.unwrap_or_else(|_| {
                let message = "the request for an access token was aborted";
                Err(Error::new(ErrorKind::Unavailable, message))
            })
        };
        timeout(remaining(deadline), attempt)
            .await
            .unwrap_or_else(|_| {
                let message = "no access token arrived in time";
                Err(Error::new(ErrorKind::Timeout, message))
            })
    }

    /// Stops using a token that the venue has refused.
    pub(crate) fn reject_token(&self, token: &Token) {
        let mut state = self.inner.tokens.state();
        let current = state.current.as_ref();
        if current.is_some_and(|current| current.expose() == token.expose()) {
            state.current = None;
            state.rejected = Some(token.clone());
        }
    }

    /// Returns the current token if it is valid for longer than `spare`.
    fn usable(&self, state: &State, spare: i64) -> Option<Token> {
        let current = state.current.as_ref();
        current.filter(|token| self.outlasts(token, spare)).cloned()
    }

    fn outlasts(&self, token: &Token, spare: i64) -> bool {
        token.expires.0.saturating_sub(self.now().0) > spare
    }

    fn replace_in_background(&self, state: &State) {
        let tokens = &self.inner.tokens;
        let failed = state.failure.as_ref().map(|(at, _)| at.elapsed());
        if failed.is_some_and(|ago| ago < ISSUE_INTERVAL) {
            return;
        }
        let Ok(replacing) = tokens.replacing.clone().try_lock_owned() else {
            return;
        };
        let client = self.clone();
        tokio::spawn(async move {
            let _replacing = replacing;
            let limit = client.inner.config.timeout;
            if let Err(error) = client.replace_token(RENEWAL, limit).await {
                tracing::warn!(%error, "could not renew the access token");
            }
        });
    }

    /// Adopts a stored token that is valid for longer than `spare`, or
    /// requests a new one. The caller holds the `replacing` lock.
    async fn replace_token(&self, spare: i64, limit: Duration) -> Result<Token, Error> {
        let result = match self.stored_token(spare) {
            Some(token) => Ok(token),
            None => match self.issue_token(limit).await {
                // Another process may have been faster.
                Err(error) => self.stored_token(spare).ok_or(error),
                issued => issued,
            },
        };
        let mut state = self.inner.tokens.state();
        state.attempts += 1;
        match &result {
            Ok(token) => {
                state.current = Some(token.clone());
                state.failure = None;
            }
            Err(error) => state.failure = Some((Instant::now(), error.clone())),
        }
        result
    }

    fn stored_token(&self, spare: i64) -> Option<Token> {
        let tokens = &self.inner.tokens;
        let token = match self.inner.config.tokens.load(&tokens.name) {
            Ok(token) => token?,
            Err(error) => {
                tracing::warn!(%error, "could not load the access token");
                return None;
            }
        };
        let state = tokens.state();
        let rejected = state.rejected.as_ref();
        let refused = rejected.is_some_and(|rejected| rejected.expose() == token.expose());
        (!refused && self.outlasts(&token, spare)).then_some(token)
    }

    async fn issue_token(&self, limit: Duration) -> Result<Token, Error> {
        let inner = &self.inner;
        let issued = inner.tokens.state().issued;
        if issued.is_some_and(|at| at.elapsed() < ISSUE_INTERVAL) {
            let message = "the venue has refused a token that it had just issued";
            return Err(Error::new(ErrorKind::Authentication, message));
        }
        let credentials = &inner.config.credentials;
        let body = serde_json::json!({
            "grant_type": "client_credentials",
            "appkey": credentials.key.expose_secret(),
            "appsecret": credentials.secret.expose_secret(),
        })
        .to_string();
        let url = format!("{}/oauth2/tokenP", inner.config.endpoints.rest);
        let build = || {
            let request = Request::post(url.clone()).body(body.clone());
            Ok(request.header("content-type", "application/json"))
        };
        let charges = [Charge::new(inner.tokens.issues.clone(), 1)];
        // The venue returns the same token when asked twice, so this may be
        // repeated like a query.
        let response = inner
            .executor
            .query(&charges, Priority::Cancel, limit, build)
            .await?;
        self.observe_time(&response);
        if !(200..300).contains(&response.status) {
            let error = error::from_response(&response);
            if error.kind == ErrorKind::RateLimited {
                let limiter = inner.executor.limiter();
                limiter.block(&inner.tokens.issues, ISSUE_INTERVAL);
            }
            return Err(error);
        }
        #[derive(Deserialize)]
        struct Issued {
            access_token: String,
            expires_in: i64,
            access_token_token_expired: Option<String>,
        }
        let issued: Issued = error::decode(&response.body)?;
        let now = self.now().0;
        let expires = now.saturating_add(issued.expires_in.saturating_mul(1000));
        // The venue may have returned an older token. A time in the past can
        // only mean that the clock of this computer is wrong.
        let stated = issued.access_token_token_expired;
        let stated = stated.and_then(|text| korean_time(&text));
        let stated = stated.filter(|stated| stated.0 > now);
        let expires = stated.map_or(expires, |stated| stated.0.min(expires));
        let token = Token::new(issued.access_token, Timestamp(expires));
        inner.tokens.state().issued = Some(Instant::now());
        if let Err(error) = inner.config.tokens.save(&inner.tokens.name, &token) {
            tracing::warn!(%error, "could not save the access token");
        }
        Ok(token)
    }

    #[cfg(test)]
    pub(crate) fn adopt_token(&self, token: Token) {
        self.inner.tokens.state().current = Some(token);
    }

    #[cfg(test)]
    pub(crate) fn token_name(&self) -> &str {
        &self.inner.tokens.name
    }
}
