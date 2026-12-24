//! Scriptable HTTP and WebSocket server standing in for a venue.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;

/// How long the server waits for a client before a test fails.
const PATIENCE: Duration = Duration::from_secs(5);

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
        body: Vec<u8>,
    },
    /// Closes the connection without a response.
    Drop,
}

impl Reply {
    /// Responds with a status and body.
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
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

/// WebSocket connection of a client. Dropping it disconnects the client.
#[derive(Debug)]
pub struct MockSocket {
    /// The request that opened the connection.
    pub request: MockRequest,
    socket: WebSocketStream<TcpStream>,
}

impl MockSocket {
    /// Sends a text message.
    ///
    /// # Panics
    ///
    /// Panics when the client has disconnected.
    pub async fn send(&mut self, text: impl Into<String>) {
        let message = Message::text(text.into());
        self.socket
            .send(message)
            .await
            .expect("the client must be connected");
    }

    /// Returns the content of the next pong frame, or `None` once the client
    /// disconnects.
    pub async fn receive_pong(&mut self) -> Option<String> {
        while let Some(Ok(message)) = self.socket.next().await {
            if let Message::Pong(content) = message {
                return Some(String::from_utf8_lossy(&content).into_owned());
            }
        }
        None
    }

    /// Returns the next text message, or `None` once the client disconnects.
    pub async fn receive(&mut self) -> Option<String> {
        while let Some(Ok(message)) = self.socket.next().await {
            if let Message::Text(text) = message {
                return Some(text.to_string());
            }
        }
        None
    }
}

/// HTTP and WebSocket server on a random local port.
#[derive(Debug)]
pub struct MockServer {
    address: SocketAddr,
    log: Log,
    sockets: tokio::sync::Mutex<mpsc::UnboundedReceiver<MockSocket>>,
}

impl MockServer {
    /// Starts a server that answers with `handler`. WebSocket requests do not
    /// reach it, see [`MockServer::accept`].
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
        let (opened, sockets) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(
                    stream,
                    handler.clone(),
                    requests.clone(),
                    opened.clone(),
                ));
            }
        });
        Self {
            address,
            log,
            sockets: tokio::sync::Mutex::new(sockets),
        }
    }

    /// Returns the next WebSocket connection.
    ///
    /// # Panics
    ///
    /// Panics when no client connects within a few seconds.
    pub async fn accept(&self) -> MockSocket {
        let mut sockets = self.sockets.lock().await;
        timeout(PATIENCE, sockets.recv())
            .await
            .expect("a client must open a WebSocket")
            .expect("the server must be running")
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

async fn serve(
    mut stream: TcpStream,
    handler: Arc<Handler>,
    log: Log,
    opened: mpsc::UnboundedSender<MockSocket>,
) {
    while let Some(request) = read(&mut stream).await {
        log.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        if let Some(key) = request.header("sec-websocket-key") {
            let response = format!(
                "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\
                 connection: upgrade\r\nsec-websocket-accept: {}\r\n\r\n",
                derive_accept_key(key.as_bytes())
            );
            if stream.write_all(response.as_bytes()).await.is_ok() {
                let socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
                // An error means that the test has ended.
                let _ = opened.send(MockSocket { request, socket });
            }
            return;
        }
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
        let response = [response.into_bytes(), body].concat();
        if stream.write_all(&response).await.is_err() {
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
