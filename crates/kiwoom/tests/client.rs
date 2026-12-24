//! Requests, tokens and errors against a mock venue.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use cex_core::{ErrorKind, InstrumentId, MarketData};
use cex_kiwoom::{Environment, Kiwoom};
use cex_testkit::mock::{MockServer, Reply};
use common::{Prefilled, TOKEN, client, config, ok, samsung, token, venue};

const QUOTE: &str =
    r#""stk_cd":"005930","cur_prc":"-70000","upl_pric":"+91000","lst_pric":"-49000""#;

#[tokio::test]
async fn sends_what_the_specification_asks_for() {
    let server = venue(|_, _, _| ok(QUOTE)).await;
    let client = client(&server);
    let ticker = client.ticker(&samsung()).await.unwrap();
    // The sign only shows the direction of the price.
    assert_eq!(ticker.last.to_string(), "70000");
    let requests = server.requests();
    let body: serde_json::Value = serde_json::from_str(&requests[0].body).unwrap();
    let expected = serde_json::json!({
        "grant_type": "client_credentials", "appkey": "app-key", "secretkey": "app-secret",
    });
    assert_eq!((requests[0].path.as_str(), body), (TOKEN, expected));
    let request = &requests[1];
    assert_eq!(request.path, "/api/dostk/stkinfo");
    assert_eq!(request.header("api-id"), Some("ka10001"));
    assert_eq!(request.header("authorization"), Some("Bearer token"));
    assert_eq!(request.header("cont-yn"), None);
    assert_eq!(request.body, r#"{"stk_cd":"005930"}"#);
}

/// The venue reports a refused token with HTTP 200.
#[tokio::test]
async fn replaces_a_refused_token_once() {
    const REFUSAL: &str =
        r#"{"return_code":3,"return_msg":"인증에 실패했습니다[8005:Token이 유효하지 않습니다]"}"#;
    for works in [true, false] {
        let server = MockServer::start(move |request| match request.path.as_str() {
            TOKEN => token("new"),
            _ if works && request.header("authorization") == Some("Bearer new") => ok(QUOTE),
            _ => Reply::new(200, REFUSAL),
        })
        .await;
        let mut config = config(&server, Environment::Live);
        config.tokens = Arc::new(Prefilled::default());
        let client = Kiwoom::new(config).unwrap();
        for _ in 0..3 {
            let result = client.ticker(&samsung()).await;
            match works {
                true => assert!(result.is_ok()),
                false => assert_eq!(result.unwrap_err().kind, ErrorKind::Authentication),
            }
        }
        // It must not ask for tokens over and over.
        assert_eq!(server.requests_to("POST", TOKEN).len(), 1);
    }
}

#[tokio::test]
async fn classifies_errors() {
    for (status, body, kind, code) in [
        (
            200,
            r#"{"return_code":2,"return_msg":"입력 값 오류입니다[1513:헤더에 authorization 필드가 없습니다]"}"#,
            ErrorKind::Validation,
            Some("1513"),
        ),
        (
            429,
            r#"{"return_code":5,"return_msg":"허용된 요청 개수를 초과하였습니다[1700:허용된 요청 개수를 초과하였습니다. API ID=ka10001]"}"#,
            ErrorKind::RateLimited,
            Some("1700"),
        ),
        (
            429,
            r#"{"return_code":5,"return_msg":"허용된 요청 개수를 초과하였습니다"}"#,
            ErrorKind::RateLimited,
            Some("5"),
        ),
        (
            200,
            r#"{"return_code":"1902","return_msg":"종목 정보가 없습니다"}"#,
            ErrorKind::NotFound,
            Some("1902"),
        ),
        (
            200,
            r#"{"return_code":3,"return_msg":"[8050:지정단말기 인증에 실패했습니다]"}"#,
            ErrorKind::Permission,
            Some("8050"),
        ),
        (
            200,
            r#"{"return_code":3,"return_msg":"[8104:모의투자 미지원]"}"#,
            ErrorKind::Unsupported,
            Some("8104"),
        ),
        (
            200,
            r#"{"return_code":1,"return_msg":"[1999:예기치 못한 에러]"}"#,
            ErrorKind::Unavailable,
            Some("1999"),
        ),
        (
            200,
            r#"{"return_code":20,"return_msg":" 다른 이유 "}"#,
            ErrorKind::Venue,
            Some("20"),
        ),
        (200, r#"{"cur_prc":"1"}"#, ErrorKind::Decode, None),
        (502, "<html>", ErrorKind::Unavailable, None),
        (200, "<html>", ErrorKind::Decode, None),
    ] {
        let server = venue(move |_, _, _| Reply::new(status, body)).await;
        let error = client(&server).ticker(&samsung()).await.unwrap_err();
        assert_eq!(
            (error.kind, error.venue_code.as_deref()),
            (kind, code),
            "{body}"
        );
        assert!(!error.message.contains("<html>"));
    }
}

/// Each function has a limit of its own.
#[tokio::test]
async fn waits_for_the_limit_of_each_function() {
    let server = venue(|id, _, _| match id {
        "ka10001" => ok(QUOTE),
        _ => ok(r#""sel_fpr_bid":"0""#),
    })
    .await;
    let check = async |environment: Environment, burst: usize| {
        let mut config = config(&server, environment);
        config.requests_per_second = None;
        let client = Kiwoom::new(config).unwrap();
        let id = InstrumentId::new(environment.venue_id(), "005930");
        let start = Instant::now();
        for _ in 0..burst {
            client.ticker(&id).await.unwrap();
        }
        // Another function is not affected.
        let _ = client.order_book(&id, 1).await;
        assert!(start.elapsed() < Duration::from_secs(1), "{environment:?}");
        client.ticker(&id).await.unwrap();
        assert!(start.elapsed() >= Duration::from_secs(1), "{environment:?}");
    };
    tokio::join!(check(Environment::Live, 5), check(Environment::Paper, 1));
}

#[tokio::test]
async fn hides_secrets() {
    let server = venue(|_, _, _| Reply::Drop).await;
    let client = client(&server);
    let error = client.ticker(&samsung()).await.unwrap_err();
    let shown = format!("{client:?} {error:?} {error}");
    for secret in ["app-key", "app-secret", "Bearer"] {
        assert!(!shown.contains(secret), "{shown}");
    }
}

#[tokio::test]
async fn refuses_products_of_the_other_environment() {
    let server = venue(|_, _, _| ok(QUOTE)).await;
    let client = Kiwoom::new(config(&server, Environment::Paper)).unwrap();
    let error = client.ticker(&samsung()).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Validation);
    assert!(server.requests().is_empty());
}
