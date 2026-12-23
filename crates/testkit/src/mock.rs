//! Scriptable HTTP server standing in for a venue.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A request as the server received it.
#[derive(Clone, Debug)]
pub struct MockRequest {
    /// HTTP method.
    pub method: String,
    /// Path without the query string.
    pub path: String,
    /// Raw query string.
    pub query: String,
    /// Request body.
    pub body: String,
    headers: Vec<(String, String)>,
}

impl MockRequest {
    /// Returns a query parameter without decoding it.
    pub fn param(&self, name: &str) -> Option<&str> {
        self.query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .find_map(|(key, value)| (key == name).then_some(value))
    }

    /// Returns a header. Names are case-insensitive.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then_some(value.as_str()))
    }
}

/// What the server does with a request.
#[derive(Clone, Debug)]
pub enum Reply {
    /// Responds.
    Send {
        /// HTTP status code.
        status: u16,
        /// Additional headers.
        headers: Vec<(String, String)>,
        /// Response body.
        body: String,
    },
    /// Closes the connection without a response.
    Drop,
}

impl Reply {
    /// Responds with a status and body.
    pub fn new(status: u16, body: impl Into<String>) -> Self {
        Self::Send {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    /// Adds a header to a response.
    #[must_use]
    pub fn header(mut self, name: &str, value: &str) -> Self {
        if let Self::Send { headers, .. } = &mut self {
            headers.push((name.into(), value.into()));
        }
        self
    }
}

type Handler = dyn Fn(&MockRequest) -> Reply + Send + Sync;
type Log = Arc<Mutex<Vec<MockRequest>>>;

/// HTTP server on a random local port.
#[derive(Debug)]
pub struct MockServer {
    address: SocketAddr,
    log: Log,
}

impl MockServer {
    /// Starts a server that answers with `handler`.
    ///
    /// # Panics
    ///
    /// Panics when no local port can be opened.
    pub async fn start(handler: impl Fn(&MockRequest) -> Reply + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local port must be available");
        let address = listener.local_addr().expect("the port must be known");
        let log = Log::default();
        let handler: Arc<Handler> = Arc::new(handler);
        let requests = log.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, handler.clone(), requests.clone()));
            }
        });
        Self { address, log }
    }

    /// Returns the base URL without a trailing slash.
    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Returns all requests so far.
    pub fn requests(&self) -> Vec<MockRequest> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Returns the requests so far with this method and path.
    pub fn requests_to(&self, method: &str, path: &str) -> Vec<MockRequest> {
        let mut requests = self.requests();
        requests.retain(|request| request.method == method && request.path == path);
        requests
    }
}

async fn serve(mut stream: TcpStream, handler: Arc<Handler>, log: Log) {
    while let Some(request) = read(&mut stream).await {
        log.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        let Reply::Send {
            status,
            headers,
            body,
        } = handler(&request)
        else {
            return;
        };
        let mut response = format!(
            "HTTP/1.1 {status} Mock\r\ncontent-length: {}\r\n",
            body.len()
        );
        for (name, value) in headers {
            response.push_str(&format!("{name}: {value}\r\n"));
        }
        response.push_str("\r\n");
        response.push_str(&body);
        if stream.write_all(response.as_bytes()).await.is_err() {
            return;
        }
    }
}

async fn read(stream: &mut TcpStream) -> Option<MockRequest> {
    let mut bytes = Vec::new();
    loop {
        if let Some(request) = parse(&String::from_utf8_lossy(&bytes)) {
            return Some(request);
        }
        if stream.read_buf(&mut bytes).await.ok()? == 0 {
            return None;
        }
    }
}

fn parse(text: &str) -> Option<MockRequest> {
    let (head, body) = text.split_once("\r\n\r\n")?;
    let mut lines = head.lines();
    let mut first = lines.next()?.split(' ');
    let (method, target) = (first.next()?, first.next()?);
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(": "))
        .map(|(name, value)| (name.into(), value.into()))
        .collect();
    let request = MockRequest {
        method: method.into(),
        path: path.into(),
        query: query.into(),
        body: body.into(),
        headers,
    };
    let length = request
        .header("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    (body.len() >= length).then_some(request)
}
