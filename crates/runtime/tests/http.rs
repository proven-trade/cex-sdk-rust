//! HTTP behavior against a local server.

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cex_core::{Error, ErrorKind};
use cex_runtime::{
    Charge, Executor, Http, HttpConfig, Limiter, Priority, Request, Response, Rule, SendFailure,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

#[derive(Clone)]
enum Reply {
    Send(&'static str),
    /// Closes the connection after reading the request.
    Drop,
    /// Reads the request and never answers.
    Hang,
}

const OK: Reply = Reply::Send("HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok");
const UNAVAILABLE: Reply =
    Reply::Send("HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n");
const SECOND: Duration = Duration::from_secs(1);

fn charge() -> [Charge; 1] {
    [Charge::new("a", 1)]
}

struct Server {
    address: SocketAddr,
    seen: Arc<Mutex<Vec<(IpAddr, String)>>>,
}

impl Server {
    /// Answers requests in order, repeating the last reply.
    async fn start(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Ok((stream, peer)) = listener.accept().await {
                tokio::spawn(serve(stream, peer.ip(), log.clone(), replies.clone()));
            }
        });
        Self { address, seen }
    }

    fn url(&self) -> String {
        format!("http://{}/path?signature=topsecret", self.address)
    }

    fn requests(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

async fn serve(
    mut stream: TcpStream,
    peer: IpAddr,
    log: Arc<Mutex<Vec<(IpAddr, String)>>>,
    replies: Vec<Reply>,
) {
    loop {
        let mut request = Vec::new();
        while !complete(&request) {
            match stream.read_buf(&mut request).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
        let index = {
            let mut log = log.lock().unwrap();
            log.push((peer, String::from_utf8(request).unwrap()));
            log.len() - 1
        };
        match &replies[index.min(replies.len() - 1)] {
            Reply::Send(text) => stream.write_all(text.as_bytes()).await.unwrap(),
            Reply::Drop => return,
            Reply::Hang => tokio::time::sleep(Duration::from_secs(60)).await,
        }
    }
}

fn complete(request: &[u8]) -> bool {
    let text = String::from_utf8_lossy(request);
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return false;
    };
    let length = head
        .lines()
        .filter_map(|line| line.split_once(": "))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map_or(0, |(_, value)| value.parse().unwrap());
    body.len() >= length
}

fn executor() -> (Executor, Arc<Limiter>) {
    let limiter = Arc::new(Limiter::new());
    let rule = Rule {
        limit: 100,
        window: SECOND,
        reserve: 0,
    };
    limiter.set_rule("a", rule);
    let http = Http::new(HttpConfig::default()).unwrap();
    (Executor::new(http, limiter.clone()), limiter)
}

async fn order(executor: &Executor, url: &str) -> Result<Response, SendFailure> {
    let build = || Ok(Request::post(url).header("x-key", "k").body("qty=1"));
    executor
        .mutate(&charge(), Priority::Order, SECOND, build)
        .await
}

fn unknown(result: Result<Response, SendFailure>) -> Error {
    match result {
        Err(SendFailure::Unknown(error)) => error,
        other => panic!("expected an unknown outcome, got {other:?}"),
    }
}

fn not_sent(result: Result<Response, SendFailure>) -> Error {
    match result {
        Err(SendFailure::NotSent(error)) => error,
        other => panic!("expected an unsent request, got {other:?}"),
    }
}

#[tokio::test]
async fn sends_method_headers_and_body() {
    let server = Server::start(vec![OK]).await;
    let response = order(&executor().0, &server.url()).await.unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(&response.body[..], b"ok");
    assert_eq!(response.header("Content-Length"), Some("2"));
    let request = server.seen.lock().unwrap()[0].1.clone();
    assert!(request.starts_with("POST /path?signature=topsecret HTTP/1.1\r\n"));
    assert!(request.contains("x-key: k\r\n"));
    assert!(request.ends_with("\r\n\r\nqty=1"));
}

#[tokio::test]
async fn a_refused_connection_means_not_sent() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/?k=topsecret", listener.local_addr().unwrap());
    drop(listener);
    let error = not_sent(order(&executor().0, &url).await);
    assert_eq!(error.kind, ErrorKind::Network);
    assert!(!format!("{error} {error:?}").contains("topsecret"));
}

#[tokio::test]
async fn a_dropped_order_is_unknown_and_sent_once() {
    let server = Server::start(vec![Reply::Drop]).await;
    let error = unknown(order(&executor().0, &server.url()).await);
    assert_eq!(error.kind, ErrorKind::Network);
    assert!(!format!("{error} {error:?}").contains("topsecret"));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn a_dropped_order_on_a_reused_connection_is_sent_once() {
    let server = Server::start(vec![OK, Reply::Drop]).await;
    let (executor, _) = executor();
    order(&executor, &server.url()).await.unwrap();
    unknown(order(&executor, &server.url()).await);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(server.requests(), 2);
}

#[tokio::test]
async fn a_response_cut_short_is_unknown() {
    let cut = Reply::Send("HTTP/1.1 200 OK\r\ncontent-length: 50\r\n\r\nok");
    let server = Server::start(vec![cut]).await;
    let error = unknown(order(&executor().0, &server.url()).await);
    assert_eq!(error.kind, ErrorKind::Timeout);
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn an_unanswered_order_times_out_as_unknown() {
    let server = Server::start(vec![Reply::Hang]).await;
    let start = Instant::now();
    let error = unknown(order(&executor().0, &server.url()).await);
    assert_eq!(error.kind, ErrorKind::Timeout);
    assert!(start.elapsed() < 2 * SECOND);
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn an_order_is_not_repeated_after_a_server_error() {
    let server = Server::start(vec![UNAVAILABLE, OK]).await;
    let response = order(&executor().0, &server.url()).await.unwrap();
    assert_eq!(response.status, 503);
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn queries_retry_once() {
    let (executor, _) = executor();
    for first in [UNAVAILABLE, Reply::Drop] {
        let server = Server::start(vec![first, OK]).await;
        let build = || Ok(Request::get(server.url()));
        let response = executor
            .query(&charge(), Priority::Query, 3 * SECOND, build)
            .await
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(server.requests(), 2);
    }
    let server = Server::start(vec![UNAVAILABLE]).await;
    let build = || Ok(Request::get(server.url()));
    let response = executor
        .query(&charge(), Priority::Query, 3 * SECOND, build)
        .await
        .unwrap();
    assert_eq!(response.status, 503);
    assert_eq!(server.requests(), 2);
}

#[tokio::test]
async fn redirects_are_returned_not_followed() {
    let redirect =
        Reply::Send("HTTP/1.1 302 Found\r\nlocation: /elsewhere\r\ncontent-length: 0\r\n\r\n");
    let server = Server::start(vec![redirect]).await;
    let response = order(&executor().0, &server.url()).await.unwrap();
    assert_eq!(response.status, 302);
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn a_rate_limit_response_blocks_later_requests() {
    let limited = Reply::Send(
        "HTTP/1.1 429 Too Many Requests\r\nretry-after: 30\r\ncontent-length: 0\r\n\r\n",
    );
    let server = Server::start(vec![limited]).await;
    let (executor, _) = executor();
    let response = order(&executor, &server.url()).await.unwrap();
    assert_eq!(response.status, 429);
    let error = not_sent(order(&executor, &server.url()).await);
    assert_eq!(error.kind, ErrorKind::RateLimited);
    assert!(error.retry_after.unwrap() > Duration::from_secs(25));
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn requests_are_built_after_the_rate_limit_wait() {
    let server = Server::start(vec![OK]).await;
    let (executor, limiter) = executor();
    limiter.block("a", Duration::from_millis(400));
    let start = Instant::now();
    let mut built = None;
    let build = || {
        built = Some(start.elapsed());
        Ok(Request::delete(server.url()))
    };
    executor
        .mutate(&charge(), Priority::Cancel, SECOND, build)
        .await
        .unwrap();
    assert!(built.unwrap() >= Duration::from_millis(400));
}

#[tokio::test]
async fn malformed_requests_are_not_sent() {
    let (executor, _) = executor();
    let bad = || Ok(Request::put("not a url?k=topsecret"));
    let error = not_sent(
        executor
            .mutate(&charge(), Priority::Order, SECOND, bad)
            .await,
    );
    assert_eq!(error.kind, ErrorKind::Validation);
    assert!(!format!("{error:?}").contains("topsecret"));
    let bad = || Ok(Request::get("http://127.0.0.1:1/").header("x-key", "top\nsecret"));
    let error = not_sent(
        executor
            .mutate(&charge(), Priority::Order, SECOND, bad)
            .await,
    );
    assert_eq!(error.kind, ErrorKind::Validation);
}

#[tokio::test]
async fn debug_output_hides_requests_and_bodies() {
    let request = Request::post("http://host/?signature=topsecret")
        .header("authorization", "topsecret")
        .body("topsecret");
    assert!(!format!("{request:?}").contains("topsecret"));
    let secret = Reply::Send("HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\ntopsecret");
    let server = Server::start(vec![secret]).await;
    let response = order(&executor().0, &server.url()).await.unwrap();
    assert!(!format!("{response:?}").contains("topsecret"));
}

/// Linux owns all of 127/8, so the server sees the address. macOS does not,
/// so binding fails, which also proves that the address is used.
#[tokio::test]
async fn uses_the_configured_local_address() {
    let server = Server::start(vec![OK]).await;
    let local: IpAddr = "127.0.0.2".parse().unwrap();
    let config = HttpConfig {
        local_ip: Some(local),
        ..HttpConfig::default()
    };
    let http = Http::new(config).unwrap();
    match http.send(Request::get(server.url()), SECOND).await {
        Ok(_) => assert_eq!(server.seen.lock().unwrap()[0].0, local),
        Err(failure) => {
            assert!(matches!(failure, SendFailure::NotSent(_)), "{failure:?}");
            assert_eq!(server.requests(), 0);
        }
    }
}

#[tokio::test]
async fn an_unlimited_timeout_is_accepted() {
    let server = Server::start(vec![OK]).await;
    let build = || Ok(Request::get(server.url()));
    let (executor, _) = executor();
    let response = executor
        .query(&charge(), Priority::Query, Duration::MAX, build)
        .await
        .unwrap();
    assert_eq!(response.status, 200);
}

#[tokio::test]
async fn oversized_responses_are_abandoned() {
    let announced = Reply::Send("HTTP/1.1 200 OK\r\ncontent-length: 9999999999\r\n\r\n");
    let chunked = Reply::Send(
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n",
    );
    for reply in [announced, chunked] {
        let server = Server::start(vec![reply]).await;
        let config = HttpConfig {
            max_body_bytes: 5,
            ..HttpConfig::default()
        };
        let http = Http::new(config).unwrap();
        let error = unknown(http.send(Request::get(server.url()), SECOND).await);
        assert_eq!(error.kind, ErrorKind::Decode);
    }
}

#[tokio::test]
async fn a_rate_limit_counts_even_if_its_body_is_cut_short() {
    let limited = Reply::Send(
        "HTTP/1.1 429 Too Many Requests\r\nretry-after: 30\r\ncontent-length: 50\r\n\r\n",
    );
    let server = Server::start(vec![limited]).await;
    let (executor, _) = executor();
    unknown(order(&executor, &server.url()).await);
    let error = not_sent(order(&executor, &server.url()).await);
    assert_eq!(error.kind, ErrorKind::RateLimited);
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn no_time_left_means_not_sent() {
    let server = Server::start(vec![OK]).await;
    let build = || Ok(Request::post(server.url()));
    let result = executor()
        .0
        .mutate(&charge(), Priority::Order, Duration::ZERO, build)
        .await;
    assert_eq!(not_sent(result).kind, ErrorKind::Timeout);
    assert_eq!(server.requests(), 0);
}
