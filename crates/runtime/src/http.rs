//! HTTP requests over one fixed route.

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

use bytes::Bytes;
use cex_core::{Error, ErrorKind};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, Url};

/// Idle connections are closed early, before venues drop them. An order sent
/// on a connection that is just being closed has an unknown outcome.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Connection settings.
#[derive(Clone, Debug)]
pub struct HttpConfig {
    /// Local address to send from. `None` lets the system choose.
    pub local_ip: Option<IpAddr>,
    /// Time limit for establishing a connection.
    pub connect_timeout: Duration,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            local_ip: None,
            connect_timeout: Duration::from_secs(5),
        }
    }
}

/// A request to send. `Debug` shows only the method.
#[derive(Clone)]
pub struct Request {
    method: Method,
    url: String,
    headers: Vec<(&'static str, String)>,
    body: Bytes,
}

impl Request {
    fn new(method: Method, url: impl Into<String>) -> Self {
        Self {
            method,
            url: url.into(),
            headers: Vec::new(),
            body: Bytes::new(),
        }
    }

    /// Creates a GET request.
    pub fn get(url: impl Into<String>) -> Self {
        Self::new(Method::GET, url)
    }

    /// Creates a POST request.
    pub fn post(url: impl Into<String>) -> Self {
        Self::new(Method::POST, url)
    }

    /// Creates a PUT request.
    pub fn put(url: impl Into<String>) -> Self {
        Self::new(Method::PUT, url)
    }

    /// Creates a DELETE request.
    pub fn delete(url: impl Into<String>) -> Self {
        Self::new(Method::DELETE, url)
    }

    /// Adds a header.
    #[must_use]
    pub fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }

    /// Sets the body.
    #[must_use]
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    fn into_reqwest(self, timeout: Duration) -> Result<reqwest::Request, Error> {
        let invalid = |what: &str| Error::new(ErrorKind::Validation, format!("invalid {what}"));
        let url = Url::parse(&self.url).map_err(|_| invalid("request URL"))?;
        let mut request = reqwest::Request::new(self.method, url);
        for (name, value) in self.headers {
            let header = HeaderName::try_from(name).map_err(|_| invalid("header name"))?;
            let mut value = HeaderValue::try_from(value)
                .map_err(|_| invalid(&format!("value of header `{name}`")))?;
            value.set_sensitive(true);
            request.headers_mut().append(header, value);
        }
        if !self.body.is_empty() {
            *request.body_mut() = Some(self.body.into());
        }
        *request.timeout_mut() = Some(timeout);
        Ok(request)
    }
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .finish_non_exhaustive()
    }
}

/// A complete response of any status. `Debug` hides headers and body.
#[derive(Clone)]
pub struct Response {
    /// HTTP status code.
    pub status: u16,
    /// Response body.
    pub body: Bytes,
    headers: HeaderMap,
}

impl Response {
    /// Returns a header as text. Names are case-insensitive.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name)?.to_str().ok()
    }
}

impl fmt::Debug for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.status)
            .field("body_len", &self.body.len())
            .finish_non_exhaustive()
    }
}

/// Why no complete response arrived.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendFailure {
    /// The request certainly never left.
    NotSent(Error),
    /// The venue may have received the request.
    Unknown(Error),
}

impl SendFailure {
    /// Drops the distinction, for requests that change nothing.
    pub fn into_error(self) -> Error {
        match self {
            Self::NotSent(error) | Self::Unknown(error) => error,
        }
    }
}

/// Connection pool bound to one route.
///
/// It never retries, never follows redirects and ignores system proxies.
#[derive(Clone, Debug)]
pub struct Http {
    client: reqwest::Client,
}

impl Http {
    /// Creates a connection pool.
    ///
    /// # Errors
    ///
    /// Fails when the TLS setup of the system cannot be used.
    pub fn new(config: HttpConfig) -> Result<Self, Error> {
        let client = reqwest::Client::builder()
            .tls_backend_rustls()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .local_address(config.local_ip)
            .connect_timeout(config.connect_timeout)
            .pool_idle_timeout(IDLE_TIMEOUT)
            .build()
            .map_err(|error| Error::new(ErrorKind::Network, root_cause(&error)))?;
        Ok(Self { client })
    }

    /// Sends a request once and reads the whole response.
    ///
    /// # Errors
    ///
    /// Any HTTP status is a success here. Failures say whether the request may
    /// have reached the venue.
    pub async fn send(&self, request: Request, timeout: Duration) -> Result<Response, SendFailure> {
        let request = request
            .into_reqwest(timeout)
            .map_err(SendFailure::NotSent)?;
        let response = self.client.execute(request).await.map_err(classify)?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = response
            .bytes()
            .await
            .map_err(|error| SendFailure::Unknown(describe(&error)))?;
        Ok(Response {
            status,
            body,
            headers,
        })
    }
}

fn classify(error: reqwest::Error) -> SendFailure {
    let described = describe(&error);
    if error.is_connect() || error.is_builder() {
        SendFailure::NotSent(described)
    } else {
        SendFailure::Unknown(described)
    }
}

fn describe(error: &reqwest::Error) -> Error {
    let kind = if error.is_timeout() {
        ErrorKind::Timeout
    } else {
        ErrorKind::Network
    };
    Error::new(kind, root_cause(error))
}

/// Text of the innermost error. The outer ones contain the signed URL.
fn root_cause(error: &reqwest::Error) -> String {
    let mut cause = std::error::Error::source(error);
    while let Some(next) = cause.and_then(std::error::Error::source) {
        cause = Some(next);
    }
    cause.map_or_else(|| "the request failed".into(), ToString::to_string)
}
