//! JWT authentication. Sign the parameters in their exact transmission order.
use super::{Krw, Protocol};
use crate::{Client, Credentials, wire::invalid};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use cex_core::{Error, ErrorKind, Timestamp};
use cex_runtime::{Failure, Priority, Query, Request, Response};
use hmac::{Hmac, KeyInit, Mac};
use secrecy::ExposeSecret;
use serde_json::{Value, json};
use sha2::{Digest, Sha256, Sha512};
use std::fmt::Write;
use uuid::Uuid;

type Params<'a> = &'a [(&'a str, &'a str)];

fn jwt(api: Protocol, keys: &Credentials, now: Timestamp, params: Params<'_>) -> String {
    let mut payload =
        json!({"access_key":keys.key.expose_secret(),"nonce":Uuid::new_v4().to_string()});
    let alg = match api {
        Protocol::Upbit => "HS512",
        Protocol::Bithumb => {
            payload["timestamp"] = json!(now.0);
            "HS256"
        }
    };
    if !params.is_empty() {
        let mut hash = Sha512::new();
        for (index, (key, value)) in params.iter().enumerate() {
            if index > 0 {
                hash.update(b"&");
            }
            hash.update(key);
            hash.update(b"=");
            hash.update(value);
        }
        let mut hex = String::with_capacity(128);
        for byte in hash.finalize() {
            let _ = write!(hex, "{byte:02x}");
        }
        payload["query_hash"] = json!(hex);
        payload["query_hash_alg"] = json!("SHA512");
    }
    let header = json!({"alg":alg,"typ":"JWT"});
    let unsigned = format!(
        "{}.{}",
        B64.encode(header.to_string()),
        B64.encode(payload.to_string())
    );
    let secret = keys.secret.expose_secret().as_bytes();
    let signature = match api {
        Protocol::Upbit => {
            let mut mac = Hmac::<Sha512>::new_from_slice(secret).expect("HMAC key");
            mac.update(unsigned.as_bytes());
            B64.encode(mac.finalize().into_bytes())
        }
        Protocol::Bithumb => {
            let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC key");
            mac.update(unsigned.as_bytes());
            B64.encode(mac.finalize().into_bytes())
        }
    };
    format!("Bearer {unsigned}.{signature}")
}

fn request(base: &str, path: &str, priority: Priority, params: Params<'_>) -> Request {
    if priority == Priority::Order {
        // serde_json's default Map would sort the keys after the JWT was signed.
        let body = params
            .iter()
            .map(|(k, v)| format!("{}:{}", json!(k), json!(v)))
            .collect::<Vec<_>>()
            .join(",");
        Request::post(format!("{base}{path}"))
            .header("content-type", "application/json")
            .body(format!("{{{body}}}"))
    } else {
        let url = params
            .iter()
            .fold(Query::new(), |q, (k, v)| q.with(k, v))
            .url(base, path);
        if priority == Priority::Cancel {
            Request::delete(url)
        } else {
            Request::get(url)
        }
    }
}

fn decode(resp: Response) -> Result<Value, Error> {
    let v = serde_json::from_slice::<Value>(&resp.body);
    if (200..300).contains(&resp.status) {
        let data = v.map_err(|_| invalid())?;
        if data.get("error").is_none() {
            return Ok(data);
        }
        return Err(invalid());
    }
    // Omit untrusted messages and unrecognized codes. Responses can contain keys.
    let name = v
        .as_ref()
        .ok()
        .and_then(|data| data["error"]["name"].as_str());
    let kind = match (resp.status, name) {
        (500..=599, _) => ErrorKind::Unavailable,
        (418 | 429, _) => ErrorKind::RateLimited,
        (401, _) => ErrorKind::Authentication,
        (403, _) => ErrorKind::Permission,
        (404 | 400, Some("order_not_found")) => ErrorKind::NotFound,
        (400, Some("insufficient_funds_bid" | "insufficient_funds_ask")) => {
            ErrorKind::InsufficientBalance
        }
        (
            400,
            Some(
                "under_min_total_bid"
                | "under_min_total_ask"
                | "invalid_price_bid"
                | "invalid_price_ask"
                | "invalid_volume"
                | "invalid_order_type",
            ),
        ) => ErrorKind::Validation,
        _ => ErrorKind::Venue,
    };
    let mut e = Error::new(kind, format!("private spot API HTTP {}", resp.status));
    if matches!(
        kind,
        ErrorKind::NotFound | ErrorKind::InsufficientBalance | ErrorKind::Validation
    ) && let Some(code) = name
    {
        e = e.with_venue_code(code);
    }
    Err(e)
}

impl<E: Krw> Client<E> {
    fn signed(&self, path: &str, priority: Priority, params: Params<'_>) -> Result<Request, Error> {
        let session = self.session()?;
        let auth = jwt(E::API, &session.keys, self.inner.now(), params);
        Ok(request(&self.inner.url, path, priority, params).header("authorization", auth))
    }
    pub(super) async fn read(&self, path: &str, params: Params<'_>) -> Result<Value, Error> {
        let charges = std::slice::from_ref(&self.session()?.charge);
        let resp = self
            .inner
            .executor
            .query(charges, Priority::Query, self.inner.timeout, || {
                self.signed(path, Priority::Query, params)
            })
            .await?;
        decode(resp)
    }
    pub(super) async fn write(
        &self,
        path: &str,
        priority: Priority,
        params: Params<'_>,
    ) -> Result<Value, Failure> {
        let charges = std::slice::from_ref(&self.session().map_err(Failure::NotSent)?.charge);
        let resp = self
            .inner
            .executor
            .mutate(charges, priority, self.inner.timeout, || {
                self.signed(path, priority, params)
            })
            .await?;
        decode(resp).map_err(|e| match e.kind {
            ErrorKind::InsufficientBalance | ErrorKind::Validation | ErrorKind::NotFound => {
                Failure::Rejected(e)
            }
            _ => Failure::Unknown(e),
        })
    }
}
