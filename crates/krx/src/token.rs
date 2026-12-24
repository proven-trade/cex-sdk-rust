//! Access tokens.

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind as IoErrorKind, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use cex_core::{Error, ErrorKind, Timestamp};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, timeout_at};

/// A token is replaced this many milliseconds before it expires.
const RENEWAL: i64 = 60 * 60 * 1000;
/// Pause after a failed renewal while the old token still works.
const FAILURE_PAUSE: Duration = Duration::from_secs(60);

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

    fn outlasts(&self, now: Timestamp, spare: i64) -> bool {
        self.expires.0.saturating_sub(now.0) > spare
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
        let stored: Stored = serde_json::from_slice(&text).map_err(|_| {
            let message = "the token file has an unexpected format";
            Error::new(ErrorKind::Decode, message)
        })?;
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
pub struct Tokens {
    name: String,
    store: Arc<dyn TokenStore>,
    /// Time limit of issuing.
    limit: Duration,
    /// Shortest time between two issued tokens.
    interval: Duration,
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

/// A client that gets tokens from its venue.
pub trait Issuer: Clone + Send + Sync + 'static {
    /// Returns the state that all clones of the client share.
    fn tokens(&self) -> &Tokens;

    /// Returns the current time.
    fn now(&self) -> Timestamp;

    /// Requests a new token.
    fn issue(&self, limit: Duration) -> impl Future<Output = Result<Token, Error>> + Send;
}

impl Tokens {
    /// Creates the state of a client. `name` is what the token is stored
    /// under. The venue is asked for a token at most once per `interval`, and
    /// each time not longer than `limit`.
    pub fn new(
        name: String,
        store: Arc<dyn TokenStore>,
        limit: Duration,
        interval: Duration,
    ) -> Self {
        Self {
            name,
            store,
            limit,
            interval,
            replacing: Arc::default(),
            state: Mutex::default(),
        }
    }

    /// Returns what the token is stored under.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Stops using a token that the venue has refused.
    pub fn reject(&self, token: &Token) {
        let mut state = self.state();
        let current = state.current.as_ref();
        if current.is_some_and(|current| current.expose() == token.expose()) {
            state.current = None;
            state.rejected = Some(token.clone());
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    fn stored(&self, now: Timestamp, spare: i64) -> Option<Token> {
        let token = match self.store.load(&self.name) {
            Ok(token) => token?,
            Err(error) => {
                tracing::warn!(%error, "could not load the access token");
                return None;
            }
        };
        let state = self.state();
        let rejected = state.rejected.as_ref();
        let refused = rejected.is_some_and(|rejected| rejected.expose() == token.expose());
        (!refused && token.outlasts(now, spare)).then_some(token)
    }
}

impl State {
    /// Returns the current token if it is valid for longer than `spare`.
    fn usable(&self, now: Timestamp, spare: i64) -> Option<Token> {
        let current = self.current.as_ref();
        current.filter(|token| token.outlasts(now, spare)).cloned()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns a valid token, replacing the current one when necessary.
///
/// # Errors
///
/// Fails when the venue issues none before the deadline.
pub async fn current<I: Issuer>(client: &I, deadline: Instant) -> Result<Token, Error> {
    let tokens = client.tokens();
    let seen = {
        let state = tokens.state();
        if let Some(token) = state.usable(client.now(), 0) {
            if state.usable(client.now(), RENEWAL).is_none() {
                replace_in_background(client, &state);
            }
            return Ok(token);
        }
        state.attempts
    };
    let attempt = async {
        let replacing = tokens.replacing.clone().lock_owned().await;
        {
            let state = tokens.state();
            if let Some(token) = state.usable(client.now(), 0) {
                return Ok(token);
            }
            if let (true, Some((_, error))) = (state.attempts != seen, &state.failure) {
                // Somebody else has just tried.
                return Err(error.clone());
            }
        }
        // Continues when this caller gives up. The venue could refuse another
        // token for a while if this one were lost.
        let client = client.clone();
        let issuing = tokio::spawn(async move {
            let _replacing = replacing;
            replace(&client, 0).await
        });
        issuing.await.unwrap_or_else(|_| {
            let message = "the request for an access token was aborted";
            Err(Error::new(ErrorKind::Unavailable, message))
        })
    };
    timeout_at(deadline, attempt).await.unwrap_or_else(|_| {
        let message = "no access token arrived in time";
        Err(Error::new(ErrorKind::Timeout, message))
    })
}

fn replace_in_background<I: Issuer>(client: &I, state: &State) {
    let tokens = client.tokens();
    let failed = state.failure.as_ref().map(|(at, _)| at.elapsed());
    if failed.is_some_and(|ago| ago < FAILURE_PAUSE) {
        return;
    }
    let Ok(replacing) = tokens.replacing.clone().try_lock_owned() else {
        return;
    };
    let client = client.clone();
    tokio::spawn(async move {
        let _replacing = replacing;
        if let Err(error) = replace(&client, RENEWAL).await {
            tracing::warn!(%error, "could not renew the access token");
        }
    });
}

/// Adopts a stored token that is valid for longer than `spare`, or requests a
/// new one. The caller holds the `replacing` lock.
async fn replace<I: Issuer>(client: &I, spare: i64) -> Result<Token, Error> {
    let tokens = client.tokens();
    let result = match tokens.stored(client.now(), spare) {
        Some(token) => Ok(token),
        None => match issue(client).await {
            // Another process may have been faster.
            Err(error) => tokens.stored(client.now(), spare).ok_or(error),
            issued => issued,
        },
    };
    let mut state = tokens.state();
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

async fn issue<I: Issuer>(client: &I) -> Result<Token, Error> {
    let tokens = client.tokens();
    let issued = tokens.state().issued;
    if issued.is_some_and(|at| at.elapsed() < tokens.interval) {
        let message = "the venue has refused a token that it had just issued";
        return Err(Error::new(ErrorKind::Authentication, message));
    }
    let token = client.issue(tokens.limit).await?;
    tokens.state().issued = Some(Instant::now());
    if let Err(error) = tokens.store.save(&tokens.name, &token) {
        tracing::warn!(%error, "could not save the access token");
    }
    Ok(token)
}
