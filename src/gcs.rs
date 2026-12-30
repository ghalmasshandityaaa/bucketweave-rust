//! Google Cloud Storage over its JSON interface.
//!
//! The access key of the credentials is the e-mail address of a service account, the secret key its
//! private key (PEM, PKCS #8). The generation of an object takes the place of its ETag, because a
//! copy can only be made conditional on that.

use crate::domain::config::{Credentials, Target};
use crate::domain::failure::Class;
use crate::domain::json::{hex, sha256_hex};
use crate::domain::limits::utc;
use crate::error::NativeError;
use crate::http::{Http, Payload, Refusal, begins_at, document, download, header, length, query, total};
use crate::net::{escape, escape_path};
use crate::ports::Clock as _;
use crate::ports::{
    Admin, Answered, Backend, BucketState, Copied, Copier, CopyObject, CorsRule, Deleter, Inspector, Listed,
    ListedPage, Lister, ObjectHead, Opened, ProviderError, PutObject, Reader, SignGet, SignPut, Signer, Stored,
    SystemClock, Writer,
};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hyper::body::Incoming;
use hyper::{Method, Response};
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use rustls::pki_types::PrivatePkcs8KeyDer;
use rustls::pki_types::pem::PemObject as _;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

const SCOPE: &str = "https://www.googleapis.com/auth/devstorage.full_control";
const TOKEN_SECONDS: i64 = 3600;
/// Keeps the store from unpacking an object whose content encoding is gzip.
const AS_STORED: (&str, &str) = ("accept-encoding", "gzip");

/// Signs as a service account.
struct Account {
    email: String,
    secret: String,
    key: RsaKeyPair,
}

impl Account {
    fn new(credentials: &Credentials) -> Result<Account, ProviderError> {
        let bad = |error: NativeError| ProviderError::new(Class::Auth).native(error);
        let secret = credentials.secret_key();
        let der = PrivatePkcs8KeyDer::from_pem_slice(secret.as_bytes()).map_err(|error| bad(error.into()))?;
        let key = RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).map_err(|error| bad(error.to_string().into()))?;
        Ok(Account { email: credentials.access_key().to_owned(), secret: secret.to_owned(), key })
    }

    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, ProviderError> {
        let mut signature = vec![0; self.key.public().modulus_len()];
        self.key
            .sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), message, &mut signature)
            .map_err(|_| ProviderError::new(Class::Auth))?;
        Ok(signature)
    }

    /// A token that Google accepts from the account itself, so no token service is asked.
    fn token(&self, now: i64) -> Result<String, ProviderError> {
        let part = |value: Value| URL_SAFE_NO_PAD.encode(value.to_string());
        let head = part(json!({ "alg": "RS256", "typ": "JWT" }));
        let claims = part(json!({
            "iss": self.email, "sub": self.email, "scope": SCOPE, "iat": now, "exp": now + TOKEN_SECONDS,
        }));
        let message = format!("{head}.{claims}");
        let signature = URL_SAFE_NO_PAD.encode(self.sign(message.as_bytes())?);
        Ok(format!("{message}.{signature}"))
    }
}

struct Known {
    account: Arc<Account>,
    token: String,
    /// Seconds since the epoch.
    until: i64,
}

struct Gcs {
    http: Http,
    endpoint: String,
    bucket: String,
    region: String,
    staging: String,
    known: Mutex<Option<Known>>,
}

/// Makes the backend of a target. No request is sent.
pub(crate) fn backend(target: &Target, connect: Duration) -> Result<Backend, NativeError> {
    let gcs = Arc::new(Gcs {
        http: Http::new(target, connect)?,
        endpoint: target.endpoint.clone(),
        bucket: target.bucket.clone(),
        region: target.region.clone(),
        staging: format!("{}/s/", target.managed_prefix),
        known: Mutex::new(None),
    });
    Ok(Backend {
        writer: Some(gcs.clone()),
        reader: Some(gcs.clone()),
        inspector: Some(gcs.clone()),
        deleter: Some(gcs.clone()),
        copier: Some(gcs.clone()),
        signer: Some(gcs.clone()),
        lister: Some(gcs.clone()),
        admin: Some(gcs),
        multipart: None,
        locker: None,
    })
}

struct Ask<'a> {
    method: Method,
    path: String,
    query: &'a [(&'a str, &'a str)],
    headers: &'a [(&'a str, &'a str)],
    payload: Payload,
    recorded_copy: bool,
}

impl Ask<'_> {
    fn new(method: Method, path: String) -> Self {
        Ask { method, path, query: &[], headers: &[], payload: Payload::Empty, recorded_copy: false }
    }

    fn json(method: Method, path: String, document: &Value) -> Self {
        let payload = Payload::Document(document.to_string().into_bytes());
        Ask { headers: &[("content-type", "application/json")], payload, ..Ask::new(method, path) }
    }
}

/// The code that `errors.json` has for the reason in an answer.
fn reason(document: &[u8]) -> Option<String> {
    let document: Value = serde_json::from_slice(document).ok()?;
    let error = &document["error"];
    let code = match error["errors"][0]["reason"].as_str()? {
        "notFound" if error["message"].as_str().is_some_and(|text| text.contains("bucket does not exist")) => {
            "NoSuchBucket"
        }
        "rateLimitExceeded" | "userRateLimitExceeded" => "SlowDown",
        "quotaExceeded" => "QuotaExceeded",
        _ => return None,
    };
    Some(code.to_owned())
}

fn generation_of(version: Option<&str>) -> Vec<(&str, &str)> {
    version.map(|version| ("generation", version)).into_iter().collect()
}

fn text(value: &Value) -> Option<String> {
    value.as_str().map(str::to_owned)
}

fn stored(found: &Value) -> Stored {
    let generation = text(&found["generation"]);
    Stored { etag: generation.clone(), version: generation }
}

fn texts(value: &Value) -> Vec<String> {
    value.as_array().into_iter().flatten().filter_map(text).collect()
}

impl Gcs {
    async fn account(&self) -> Result<(Arc<Account>, String), ProviderError> {
        let given = self.http.keys.current().await?;
        let now = SystemClock.now_ms() / 1000;
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let same = known
            .as_ref()
            .filter(|known| known.account.email == given.access_key() && known.account.secret == given.secret_key());
        if let Some(known) = same.filter(|known| known.until > now + 60) {
            return Ok((known.account.clone(), known.token.clone()));
        }
        let account = match same {
            Some(known) => known.account.clone(),
            None => Arc::new(Account::new(&given)?),
        };
        let token = account.token(now)?;
        *known = Some(Known { account: account.clone(), token: token.clone(), until: now + TOKEN_SECONDS });
        Ok((account, token))
    }

    fn object(&self, key: &str) -> String {
        format!("{}/o/{}", self.path(), escape(key))
    }

    fn path(&self) -> String {
        format!("/storage/v1/b/{}", escape(&self.bucket))
    }

    async fn send(&self, ask: Ask<'_>) -> Result<Response<Incoming>, Refusal> {
        let (_, token) = self.account().await?;
        let mark = if ask.query.is_empty() { "" } else { "?" };
        let url = format!("{}{}{mark}{}", self.endpoint, ask.path, query(ask.query));
        let bearer = format!("Bearer {token}");
        let mut headers = vec![("authorization", bearer.as_str())];
        headers.extend(ask.headers);
        let answer = self.http.send(ask.method, &url, &headers, ask.payload).await?;
        let status = answer.status();
        if status.is_success() {
            return Ok(answer);
        }
        let given = answer.headers().clone();
        let code = reason(&document(answer).await.unwrap_or_default());
        Err(Refusal::new(status.as_u16(), &given, code, ask.recorded_copy))
    }

    async fn ask(&self, ask: Ask<'_>) -> Result<Value, Refusal> {
        let document = document(self.send(ask).await?).await?;
        let value = serde_json::from_slice(&document);
        Ok(value.map_err(|error| ProviderError::new(Class::Transient).native(error))?)
    }

    async fn patch(&self, document: Value) -> Result<(), ProviderError> {
        self.send(Ask::json(Method::PATCH, self.path(), &document)).await?;
        Ok(())
    }

    async fn presign(&self, request: &ToSign<'_>) -> Result<String, ProviderError> {
        let (account, _) = self.account().await?;
        let host = self.endpoint.split_once("://").map_or("", |(_, host)| host);
        let path = signed_path(&account.email, host, request, |message| account.sign(message))?;
        Ok(format!("{}{path}", self.endpoint))
    }
}

struct ToSign<'a> {
    method: &'a str,
    path: String,
    headers: BTreeMap<String, String>,
    query: Vec<(&'a str, &'a str)>,
    expires_in: u32,
    now: i64,
}

/// Path and query of a V4 signed URL.
fn signed_path(
    email: &str,
    host: &str,
    request: &ToSign<'_>,
    sign: impl Fn(&[u8]) -> Result<Vec<u8>, ProviderError>,
) -> Result<String, ProviderError> {
    let (year, month, day, hour, minute, second) = utc(request.now);
    let date = format!("{year:04}{month:02}{day:02}");
    let time = format!("{date}T{hour:02}{minute:02}{second:02}Z");
    let mut headers: BTreeMap<String, String> = request
        .headers
        .iter()
        .map(|(name, value)| (name.to_lowercase(), value.split_whitespace().collect::<Vec<_>>().join(" ")))
        .collect();
    headers.insert("host".to_owned(), host.to_owned());
    let names = headers.keys().map(String::as_str).collect::<Vec<_>>().join(";");
    let scope = format!("{date}/auto/storage/goog4_request");
    let credential = format!("{email}/{scope}");
    let expires = request.expires_in.to_string();
    let mut asked = vec![
        ("X-Goog-Algorithm", "GOOG4-RSA-SHA256"),
        ("X-Goog-Credential", credential.as_str()),
        ("X-Goog-Date", time.as_str()),
        ("X-Goog-Expires", expires.as_str()),
        ("X-Goog-SignedHeaders", names.as_str()),
    ];
    asked.extend(&request.query);
    asked.sort_unstable();
    let asked = query(&asked);
    let lines: String = headers.iter().map(|(name, value)| format!("{name}:{value}\n")).collect();
    let canonical = [request.method, &request.path, &asked, &lines, &names, "UNSIGNED-PAYLOAD"].join("\n");
    let message = format!("GOOG4-RSA-SHA256\n{time}\n{scope}\n{}", sha256_hex(canonical));
    let signature = hex(&sign(message.as_bytes())?);
    Ok(format!("{}?{asked}&X-Goog-Signature={signature}", request.path))
}

impl Writer for Gcs {
    fn put(&self, object: PutObject) -> Answered<'_, Stored> {
        Box::pin(async move {
            let found = self
                .ask(Ask {
                    query: &[("uploadType", "media"), ("name", &object.key)],
                    headers: &[("content-type", &object.content_type)],
                    payload: Payload::Stream(object.body, object.size),
                    ..Ask::new(Method::POST, format!("/upload{}/o", self.path()))
                })
                .await?;
            Ok(stored(&found))
        })
    }
}

impl Reader for Gcs {
    fn get<'a>(&'a self, key: &'a str, version: Option<&'a str>, range: Option<(u64, u64)>) -> Answered<'a, Opened> {
        Box::pin(async move {
            let mut given = generation_of(version);
            given.push(("alt", "media"));
            let wanted = range.map(|(first, last)| format!("bytes={first}-{last}"));
            let mut headers = vec![AS_STORED];
            headers.extend(wanted.iter().map(|range| ("range", range.as_str())));
            let ask = Ask {
                query: &given,
                headers: &headers,
                recorded_copy: true,
                ..Ask::new(Method::GET, self.object(key))
            };
            let answer = self.send(ask).await?;
            if range.is_some_and(|(first, _)| !begins_at(answer.headers(), first)) {
                return Err(ProviderError::new(Class::Integrity));
            }
            let headers = answer.headers();
            // The generation stands for the ETag here.
            let etag = header(headers, "x-goog-generation").map(str::to_owned);
            Ok(Opened { size: length(headers).unwrap_or(0), total: total(headers), etag, body: download(answer) })
        })
    }
}

impl Inspector for Gcs {
    fn head<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, Option<ObjectHead>> {
        Box::pin(async move {
            let given = generation_of(version);
            let ask = Ask { query: &given, recorded_copy: true, ..Ask::new(Method::GET, self.object(key)) };
            let found = match self.ask(ask).await {
                Err(refusal) if refusal.is_missing_object() => return Ok(None),
                other => other?,
            };
            let Stored { etag, version } = stored(&found);
            Ok(Some(ObjectHead {
                size: found["size"].as_str().and_then(|size| size.parse().ok()).unwrap_or(0),
                etag,
                version,
                content_type: text(&found["contentType"]),
                sha256: None,
            }))
        })
    }
}

impl Deleter for Gcs {
    fn delete<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, ()> {
        Box::pin(async move {
            // With a generation the bytes are gone also from a bucket that keeps versions.
            let given = generation_of(version);
            let ask = Ask { query: &given, recorded_copy: true, ..Ask::new(Method::DELETE, self.object(key)) };
            match self.send(ask).await {
                Err(refusal) if !refusal.is_missing_object() => Err(refusal.error),
                _ => Ok(()),
            }
        })
    }

    fn versions<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>> {
        Box::pin(async move {
            let mut found = Vec::new();
            let mut next = String::new();
            loop {
                let mut given = vec![("prefix", key), ("versions", "true")];
                if !next.is_empty() {
                    given.push(("pageToken", &next));
                }
                let ask = Ask { query: &given, ..Ask::new(Method::GET, format!("{}/o", self.path())) };
                let page = self.ask(ask).await?;
                let rows = page["items"].as_array().map(Vec::as_slice).unwrap_or_default();
                let own = |row: &&Value| row["name"].as_str() == Some(key);
                found.extend(rows.iter().filter(own).filter_map(|row| text(&row["generation"])));
                next = text(&page["nextPageToken"]).unwrap_or_default();
                if next.is_empty() || !rows.iter().all(|row| own(&row)) {
                    return Ok(found);
                }
            }
        })
    }
}

impl Copier for Gcs {
    fn copy(&self, copy: CopyObject) -> Answered<'_, Copied> {
        Box::pin(async move {
            let path =
                format!("{}/rewriteTo/b/{}/o/{}", self.object(&copy.from), escape(&self.bucket), escape(&copy.to));
            let document = json!({ "contentType": copy.content_type });
            let mut token = String::new();
            loop {
                let mut given = vec![("ifSourceGenerationMatch", copy.if_match.as_str())];
                if !token.is_empty() {
                    given.push(("rewriteToken", &token));
                }
                let ask = Ask { query: &given, ..Ask::json(Method::POST, path.clone(), &document) };
                let found = match self.ask(ask).await {
                    Err(refusal) if matches!(refusal.status, 404 | 412) => return Ok(Copied::SourceChanged),
                    other => other?,
                };
                if found["done"] == true {
                    return Ok(Copied::Done(stored(&found["resource"])));
                }
                // shortcut: rounds after the first are not counted; within one bucket the first is documented to finish.
                token = text(&found["rewriteToken"]).ok_or_else(|| ProviderError::new(Class::Transient))?;
            }
        })
    }
}

impl Signer for Gcs {
    /// Here the store checks the length itself.
    fn ticket_headers(&self, size: u64) -> BTreeMap<String, String> {
        [("x-goog-content-length-range".to_owned(), format!("{size},{size}"))].into()
    }

    fn credentials_end(&self) -> Answered<'_, Option<i64>> {
        Box::pin(async { Ok(self.http.keys.current().await?.expires_at_ms) })
    }

    fn sign_get(&self, get: SignGet) -> Answered<'_, String> {
        Box::pin(async move {
            let mut query = generation_of(get.version.as_deref());
            query.extend(get.content_disposition.as_deref().map(|value| ("response-content-disposition", value)));
            query.extend(get.content_type.as_deref().map(|value| ("response-content-type", value)));
            let path = format!("/{}/{}", escape(&self.bucket), escape_path(&get.key));
            let headers = BTreeMap::new();
            self.presign(&ToSign { method: "GET", path, headers, query, expires_in: get.expires_in, now: get.now })
                .await
        })
    }

    fn sign_put(&self, put: SignPut) -> Answered<'_, String> {
        Box::pin(async move {
            let path = format!("/{}/{}", escape(&self.bucket), escape_path(&put.key));
            let (headers, query) = (put.headers, Vec::new());
            self.presign(&ToSign { method: "PUT", path, headers, query, expires_in: put.expires_in, now: put.now })
                .await
        })
    }
}

impl Lister for Gcs {
    fn list<'a>(&'a self, prefix: &'a str, after: &'a str, limit: u32) -> Answered<'a, ListedPage> {
        Box::pin(async move {
            // `startOffset` is inclusive, so one more is asked for.
            let most = (limit + 1).to_string();
            let mut given = vec![("prefix", prefix), ("maxResults", most.as_str())];
            if !after.is_empty() {
                given.push(("startOffset", after));
            }
            let mut items: Vec<Listed> = Vec::new();
            let mut next = None;
            // A page can be empty and still not be the last.
            let more = loop {
                let mut query = given.clone();
                query.extend(next.as_deref().map(|token| ("pageToken", token)));
                let ask = Ask { query: &query, ..Ask::new(Method::GET, format!("{}/o", self.path())) };
                let page = self.ask(ask).await?;
                let rows = page["items"].as_array().into_iter().flatten();
                items.extend(rows.filter_map(|row| {
                    Some(Listed {
                        key: text(&row["name"]).filter(|name| name.as_str() > after)?,
                        size: row["size"].as_str()?.parse().ok()?,
                        etag: text(&row["generation"]),
                    })
                }));
                next = text(&page["nextPageToken"]);
                if !items.is_empty() || next.is_none() {
                    break items.len() > limit as usize || next.is_some();
                }
            };
            items.truncate(limit as usize);
            Ok(ListedPage { items, more })
        })
    }
}

impl Admin for Gcs {
    fn inspect(&self) -> Answered<'_, BucketState> {
        Box::pin(async {
            let found = match self.ask(Ask::new(Method::GET, self.path())).await {
                Err(refusal) if refusal.status == 404 => return Ok(BucketState::default()),
                other => other?,
            };
            let cors = found["cors"].as_array().into_iter().flatten();
            let rules = found["lifecycle"]["rule"].as_array().into_iter().flatten();
            let mut staging = rules.filter(|rule| rule["condition"]["matchesPrefix"] == json!([self.staging]));
            Ok(BucketState {
                exists: true,
                versioning: Some(found["versioning"]["enabled"] == true),
                cors: Some(
                    cors.map(|rule| CorsRule {
                        origins: texts(&rule["origin"]),
                        methods: texts(&rule["method"]),
                        headers: texts(&rule["responseHeader"]),
                        max_age_seconds: rule["maxAgeSeconds"].as_u64().unwrap_or(0) as u32,
                    })
                    .collect(),
                ),
                staging_expiry_days: staging
                    .next()
                    .and_then(|rule| rule["condition"]["age"].as_u64())
                    .map(|n| n as u32),
            })
        })
    }

    fn create(&self) -> Answered<'_, ()> {
        Box::pin(async {
            let (account, _) = self.account().await?;
            // The project of a service account is in its address.
            let domain = account.email.split_once('@').map_or("", |(_, domain)| domain);
            let project = domain.split('.').next().unwrap_or_default();
            let mut document = json!({ "name": self.bucket });
            if !self.region.is_empty() {
                document["location"] = self.region.clone().into();
            }
            let query = [("project", project)];
            self.send(Ask { query: &query, ..Ask::json(Method::POST, "/storage/v1/b".to_owned(), &document) }).await?;
            Ok(())
        })
    }

    fn delete_empty(&self) -> Answered<'_, ()> {
        Box::pin(async {
            self.send(Ask::new(Method::DELETE, self.path())).await?;
            Ok(())
        })
    }

    fn set_cors<'a>(&'a self, rules: &'a [CorsRule]) -> Answered<'a, ()> {
        // The store has one list for the headers that may be sent and the ones that may be read.
        let rules: Value = rules
            .iter()
            .map(|rule| {
                json!({
                    "origin": rule.origins, "method": rule.methods, "responseHeader": rule.headers,
                    "maxAgeSeconds": rule.max_age_seconds,
                })
            })
            .collect();
        Box::pin(self.patch(json!({ "cors": rules })))
    }

    fn set_versioning(&self, enabled: bool) -> Answered<'_, ()> {
        Box::pin(self.patch(json!({ "versioning": { "enabled": enabled } })))
    }

    fn expire<'a>(&'a self, prefix: &'a str, days: u32) -> Answered<'a, ()> {
        Box::pin(async move {
            let found = self.ask(Ask::new(Method::GET, self.path())).await?;
            let rules = found["lifecycle"]["rule"].as_array().into_iter().flatten();
            let mut rules: Vec<Value> =
                rules.filter(|rule| rule["condition"]["matchesPrefix"] != json!([prefix])).cloned().collect();
            rules.push(
                json!({ "action": { "type": "Delete" }, "condition": { "age": days, "matchesPrefix": [prefix] } }),
            );
            self.patch(json!({ "lifecycle": { "rule": rules } })).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What google-cloud-storage 3.18.2 for Python makes of the same request with the same signer.
    #[test]
    fn a_signature_covers_the_canonical_request() {
        let headers = [("content-type", "text/plain"), ("x-goog-content-length-range", "5,5")];
        let request = ToSign {
            method: "PUT",
            path: "/b/a%20b".to_owned(),
            headers: headers.map(|(name, value)| (name.to_owned(), value.to_owned())).into(),
            query: Vec::new(),
            expires_in: 60,
            now: 1_798_362_487_000,
        };
        let path = signed_path("tester@bw.iam.gserviceaccount.com", "storage.googleapis.com", &request, |message| {
            assert_eq!(
                std::str::from_utf8(message).unwrap(),
                "GOOG4-RSA-SHA256\n20261227T090807Z\n20261227/auto/storage/goog4_request\n\
                 2b057e8e2a262ac2431dbd4fba70c22fa16f33a59505197e8af1a388ad81e505"
            );
            Ok(vec![1, 2])
        });
        assert_eq!(
            path.unwrap(),
            "/b/a%20b?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=tester%40bw.iam.gserviceaccount.com%2F2\
             0261227%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20261227T090807Z&X-Goog-Expires=60&X-Goog-Signe\
             dHeaders=content-type%3Bhost%3Bx-goog-content-length-range&X-Goog-Signature=0102"
        );
    }
}
