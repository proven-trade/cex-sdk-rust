//! Tokens and requests against a mock venue.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cex_core::{Error, ErrorKind, Timestamp};
use cex_krx::token::Issuer;
use cex_krx::{Date, time_of_day};
use cex_runtime::{Clock, Priority, Query};
use cex_testkit::mock::{MockRequest, MockServer, Reply};

use crate::client::{Call, Page};
use crate::{
    Account, Config, Credentials, Environment, FileStore, Kis, MemoryStore, Token, TokenStore,
};

const TOKEN: &str = "/oauth2/tokenP";
const DATA: &str = "/uapi/data";
const CALL: Call = Call {
    path: DATA,
    live: "TTTC1R",
    paper: Some("VTTC1R"),
};
const EXPIRED: &str = r#"{"rt_cd":"1","msg_cd":"EGW00123","msg1":"기간이 만료된 token 입니다."}"#;

fn hours(count: i64) -> Timestamp {
    Timestamp(Clock::new().now().0 + count * 3_600_000)
}

fn issued(name: &str) -> Reply {
    Reply::new(
        200,
        format!(r#"{{"access_token":"{name}","token_type":"Bearer","expires_in":86400}}"#),
    )
}

fn config(server: &MockServer, environment: Environment) -> Config {
    let mut config = Config::new(environment, Credentials::new("app-key", "app-secret"));
    config.endpoints.rest = server.url();
    config.requests_per_second = 1000;
    config.account = Some(Account::new("12345678", "01").unwrap());
    config
}

fn client(server: &MockServer, store: Arc<dyn TokenStore>) -> Kis {
    let mut config = config(server, Environment::Paper);
    config.tokens = store;
    Kis::new(config).unwrap()
}

async fn ask(client: &Kis) -> Result<Page, Error> {
    let query = Query::new().with("CANO", "12345678");
    client.query(CALL, Priority::Query, &query, false).await
}

fn bearer(request: &MockRequest) -> &str {
    request.header("authorization").unwrap()
}

/// Issues `token1`, `token2`, … and accepts only what `valid` allows.
async fn venue(valid: impl Fn(&str) -> bool + Send + Sync + 'static) -> MockServer {
    let count = AtomicUsize::new(0);
    MockServer::start(move |request| {
        if request.path == TOKEN {
            let number = count.fetch_add(1, Ordering::Relaxed) + 1;
            return issued(&format!("token{number}"));
        }
        match valid(bearer(request).trim_start_matches("Bearer ")) {
            true => Reply::new(200, r#"{"rt_cd":"0","msg_cd":"OK","msg1":"ok"}"#),
            false => Reply::new(500, EXPIRED),
        }
    })
    .await
}

fn tokens_issued(server: &MockServer) -> usize {
    server.requests_to("POST", TOKEN).len()
}

#[tokio::test]
async fn concurrent_requests_share_one_token() {
    let server = venue(|_| true).await;
    let client = client(&server, Arc::new(MemoryStore::default()));
    let calls = (0..20).map(|_| {
        let client = client.clone();
        tokio::spawn(async move { ask(&client).await.map(|_| ()) })
    });
    for call in calls.collect::<Vec<_>>() {
        call.await.unwrap().unwrap();
    }
    assert_eq!(tokens_issued(&server), 1);
    let sent = server.requests_to("GET", DATA);
    assert_eq!(sent.len(), 20);
    assert_eq!(bearer(&sent[0]), "Bearer token1");
    for (name, value) in [
        ("appkey", "app-key"),
        ("appsecret", "app-secret"),
        ("tr_id", "VTTC1R"),
        ("custtype", "P"),
    ] {
        assert_eq!(sent[0].header(name), Some(value));
    }
}

#[tokio::test]
async fn reuses_a_stored_token() {
    let server = venue(|_| true).await;
    let store = Arc::new(MemoryStore::default());
    ask(&client(&server, store.clone())).await.unwrap();
    ask(&client(&server, store)).await.unwrap();
    assert_eq!(tokens_issued(&server), 1);
}

#[tokio::test]
async fn replaces_an_expired_token() {
    let server = venue(|token| token == "token1").await;
    let store = Arc::new(MemoryStore::default());
    let client = client(&server, store.clone());
    store
        .save(client.tokens().name(), &Token::new("old", hours(-1)))
        .unwrap();
    ask(&client).await.unwrap();
    assert_eq!(server.requests_to("GET", DATA).len(), 1);
}

/// Orders must not wait for a token while the old one still works.
#[tokio::test]
async fn renews_in_the_background_before_expiry() {
    let server = venue(|_| true).await;
    let store = Arc::new(MemoryStore::default());
    let client = client(&server, store.clone());
    store
        .save(
            client.tokens().name(),
            &Token::new("old", Timestamp(hours(1).0 - 60_000)),
        )
        .unwrap();
    let last = || server.requests_to("GET", DATA).pop().unwrap();
    ask(&client).await.unwrap();
    assert_eq!(bearer(&last()), "Bearer old");
    let renewed = async {
        while bearer(&last()) != "Bearer token1" {
            tokio::time::sleep(Duration::from_millis(5)).await;
            ask(&client).await.unwrap();
        }
    };
    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, renewed).await.unwrap();
    assert_eq!(tokens_issued(&server), 1);
}

#[tokio::test]
async fn replaces_a_refused_token_once() {
    let server = venue(|token| token == "token1").await;
    let store = Arc::new(MemoryStore::default());
    let client = client(&server, store.clone());
    store
        .save(client.tokens().name(), &Token::new("revoked", hours(20)))
        .unwrap();
    let calls = (0..10).map(|_| {
        let client = client.clone();
        tokio::spawn(async move { ask(&client).await.map(|_| ()) })
    });
    for call in calls.collect::<Vec<_>>() {
        call.await.unwrap().unwrap();
    }
    assert_eq!(tokens_issued(&server), 1);
    let stored = store.load(client.tokens().name()).unwrap().unwrap();
    assert_eq!(stored.expose(), "token1");
}

/// The venue notifies the account holder about every token.
#[tokio::test]
async fn does_not_request_tokens_over_and_over() {
    let server = venue(|_| false).await;
    let client = client(&server, Arc::new(MemoryStore::default()));
    for _ in 0..3 {
        let error = ask(&client).await.err().unwrap();
        assert_eq!(error.kind, ErrorKind::Authentication);
    }
    assert_eq!(tokens_issued(&server), 1);
}

#[tokio::test]
async fn concurrent_requests_share_a_failure() {
    let refusal = r#"{"error_code":"EGW00103","error_description":"유효하지 않은 AppKey입니다."}"#;
    let server = MockServer::start(move |_| Reply::new(403, refusal)).await;
    let client = client(&server, Arc::new(MemoryStore::default()));
    let results = tokio::join!(ask(&client), ask(&client), ask(&client));
    let error = results.2.err().unwrap();
    assert_eq!(error.kind, ErrorKind::Authentication);
    assert_eq!(error.venue_code.as_deref(), Some("EGW00103"));
    assert_eq!(error.message, "유효하지 않은 AppKey입니다.");
    assert_eq!(tokens_issued(&server), 1);
}

/// Of two processes that start together, only one gets a token.
#[tokio::test]
async fn adopts_the_token_of_another_process() {
    let store = Arc::new(MemoryStore::default());
    let other = store.clone();
    let name = Arc::new(std::sync::OnceLock::<String>::new());
    let known = name.clone();
    let server = MockServer::start(move |request| {
        if request.path == TOKEN {
            let token = Token::new("theirs", hours(24));
            other.save(known.get().unwrap(), &token).unwrap();
            let refusal = r#"{"error_code":"EGW00133","error_description":"1분당 1회"}"#;
            return Reply::new(403, refusal);
        }
        Reply::new(200, r#"{"rt_cd":"0"}"#)
    })
    .await;
    let client = client(&server, store);
    name.set(client.tokens().name().into()).unwrap();
    ask(&client).await.unwrap();
    assert_eq!(bearer(&server.requests()[1]), "Bearer theirs");
}

#[tokio::test]
async fn environments_do_not_share_tokens() {
    let server = venue(|_| true).await;
    let store = Arc::new(MemoryStore::default());
    for environment in [Environment::Live, Environment::Paper] {
        let mut config = config(&server, environment);
        config.tokens = store.clone();
        ask(&Kis::new(config).unwrap()).await.unwrap();
    }
    assert_eq!(tokens_issued(&server), 2);
    let sent = server.requests_to("GET", DATA);
    assert_eq!(sent[0].header("tr_id"), Some("TTTC1R"));
    assert_eq!(sent[1].header("tr_id"), Some("VTTC1R"));
}

#[tokio::test]
async fn refuses_what_paper_trading_lacks() {
    let server = venue(|_| true).await;
    let client = client(&server, Arc::new(MemoryStore::default()));
    let call = Call {
        paper: None,
        ..CALL
    };
    let query = Query::new();
    let result = client.query(call, Priority::Query, &query, false);
    assert_eq!(result.await.err().unwrap().kind, ErrorKind::Unsupported);
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn reports_errors_and_further_pages() {
    let server = MockServer::start(|request| match request.path.as_str() {
        TOKEN => issued("a"),
        _ if request.header("tr_cont") == Some("N") => {
            Reply::new(200, r#"{"rt_cd":"1","msg_cd":"EGW00201","msg1":"초과  "}"#)
        }
        _ => Reply::new(200, r#"{"rt_cd":"0"}"#).header("tr_cont", "M"),
    })
    .await;
    let client = client(&server, Arc::new(MemoryStore::default()));
    assert!(ask(&client).await.unwrap().more);
    let query = Query::new();
    let next = client.query(CALL, Priority::Query, &query, true);
    let error = next.await.err().unwrap();
    assert_eq!(error.kind, ErrorKind::RateLimited);
    assert_eq!(error.message, "초과");
}

#[tokio::test]
async fn hides_secrets() {
    let server = MockServer::start(|request| match request.path.as_str() {
        TOKEN => issued("the-token"),
        _ => Reply::Drop,
    })
    .await;
    let store = Arc::new(MemoryStore::default());
    let client = client(&server, store.clone());
    let error = ask(&client).await.err().unwrap();
    let token = Token::new("the-token", hours(1));
    let shown = format!("{client:?} {error:?} {error} {token:?} {store:?}");
    for secret in ["app-key", "app-secret", "the-token", "12345678"] {
        assert!(!shown.contains(secret), "{shown}");
    }
}

/// A repeated request returns the old token, which expires earlier.
#[tokio::test]
async fn believes_the_expiry_time_of_the_venue() {
    // Whole seconds, like the venue.
    let soon = hours(2).0 / 1000 * 1000;
    for (stated, expected) in [(soon, Some(soon)), (soon - 7 * 86_400_000, None)] {
        let stated = Timestamp(stated);
        let (date, time) = (Date::of(stated).to_string(), time_of_day(stated));
        let body = format!(
            r#"{{"access_token":"a","expires_in":86400,
            "access_token_token_expired":"{}-{}-{} {}:{}:{}"}}"#,
            &date[..4],
            &date[4..6],
            &date[6..],
            &time[..2],
            &time[2..4],
            &time[4..]
        );
        let server = MockServer::start(move |request| match request.path.as_str() {
            TOKEN => Reply::new(200, body.clone()),
            _ => Reply::new(200, r#"{"rt_cd":"0"}"#),
        })
        .await;
        let store = Arc::new(MemoryStore::default());
        let client = client(&server, store.clone());
        // With a wrong clock, the second request must not fail either.
        ask(&client).await.unwrap();
        ask(&client).await.unwrap();
        let token = store.load(client.tokens().name()).unwrap().unwrap();
        match expected {
            Some(expires) => assert_eq!(token.expires().0, expires),
            None => assert!(token.expires() > hours(23)),
        }
    }
}

#[test]
fn checks_account_numbers() {
    for (number, product) in [("1234567", "01"), ("12345678", "1"), ("1234567a", "01")] {
        let error = Account::new(number, product).unwrap_err();
        assert_eq!(error.kind, ErrorKind::Validation);
        assert!(!error.to_string().contains(number));
    }
}

#[test]
fn stores_tokens_in_private_files() {
    let directory = std::env::temp_dir().join(format!("cex-kis-{}", std::process::id()));
    let store = FileStore::new(&directory);
    assert!(store.load("a").unwrap().is_none());
    store.save("a", &Token::new("one", Timestamp(1))).unwrap();
    store.save("a", &Token::new("two", Timestamp(2))).unwrap();
    let token = store.load("a").unwrap().unwrap();
    assert_eq!((token.expose(), token.expires()), ("two", Timestamp(2)));
    assert!(store.load("b").unwrap().is_none());
    let files: Vec<_> = std::fs::read_dir(&directory).unwrap().collect();
    assert_eq!(files.len(), 1);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let file = files[0].as_ref().unwrap();
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    std::fs::write(directory.join("a.json"), "{").unwrap();
    assert_eq!(store.load("a").unwrap_err().kind, ErrorKind::Decode);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// The first caller gives up while the venue is issuing. Another token would
/// be refused for a minute.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_caller_does_not_lose_the_token() {
    let issues = Arc::new(AtomicUsize::new(0));
    let counter = issues.clone();
    let server = MockServer::start(move |request| {
        if request.path == "/oauth2/tokenP" {
            counter.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(400));
            return issued("one");
        }
        Reply::new(200, r#"{"rt_cd":"0","msg_cd":"OK","msg1":""}"#)
    })
    .await;
    let client = client(&server, Arc::new(MemoryStore::default()));
    let first = tokio::time::timeout(Duration::from_millis(200), ask(&client)).await;
    assert!(first.is_err());
    assert!(ask(&client).await.is_ok());
    assert_eq!(issues.load(Ordering::SeqCst), 1);
}

/// Order lookups compare times, so a wrong local clock must not matter.
#[tokio::test]
async fn follows_the_clock_of_the_venue() {
    let server = MockServer::start(move |request| {
        let reply = match request.path.as_str() {
            "/oauth2/tokenP" => issued("one"),
            _ => Reply::new(200, r#"{"rt_cd":"0","msg_cd":"OK","msg1":""}"#),
        };
        reply.header("date", "Wed, 01 Jan 2098 00:00:00 GMT")
    })
    .await;
    let client = client(&server, Arc::new(MemoryStore::default()));
    ask(&client).await.unwrap();
    let ahead = client.now().0 - 4_039_372_800_000;
    assert!((0..60_000).contains(&ahead), "{ahead}");
}
