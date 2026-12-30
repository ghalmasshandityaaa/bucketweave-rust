//! An HTTP proxy that fails as told and remembers every request that arrived.

use bytes::Bytes;
use futures_util::{StreamExt as _, stream};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

type Failed = Box<dyn std::error::Error + Send + Sync>;
type Answer = Response<UnsyncBoxBody<Bytes, Failed>>;

/// A rule has `method`, `path` (a part of it) and `nth` (from 1, among the requests that match), and
/// an `action`. What is missing matches everything; the first rule that is due wins.
///
/// | action | |
/// |---|---|
/// | `respond` | answers `status`, `headers`, `body` without forwarding |
/// | `drop` | reads the request and closes the connection |
/// | `drop-response` | forwards, then closes without the answer |
/// | `delay` | waits `delayMs`, then forwards |
/// | `truncate` | only the first `bytes` of the body of the answer |
/// | `corrupt` | flips a bit of the byte at `offset` of it |
pub struct Proxy {
    pub url: String,
    state: Arc<State>,
    server: JoinHandle<()>,
}

struct State {
    /// Host and port behind it.
    target: String,
    rules: Vec<Value>,
    matches: Mutex<Vec<u64>>,
    log: Mutex<Vec<String>>,
}

fn full(bytes: impl Into<Bytes>) -> UnsyncBoxBody<Bytes, Failed> {
    Full::new(bytes.into()).map_err(|never| match never {}).boxed_unsync()
}

impl Proxy {
    /// In front of `target`, for example `http://127.0.0.1:9000`. The `Host` of a request stays, so
    /// that signatures stay valid.
    pub async fn new(target: &str, rules: Value) -> Proxy {
        let rules = rules.as_array().cloned().unwrap_or_default();
        let state = Arc::new(State {
            target: target.trim_start_matches("http://").split('/').next().unwrap().to_owned(),
            matches: Mutex::new(vec![0; rules.len()]),
            rules,
            log: Mutex::default(),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let shared = state.clone();
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = shared.clone();
                tokio::spawn(async move {
                    let service = service_fn(|request| state.handle(request));
                    // An error of the service closes the connection without an answer.
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Proxy { url, state, server }
    }

    /// Requests that arrived, by method.
    pub fn count(&self) -> BTreeMap<String, usize> {
        let mut out = BTreeMap::new();
        for method in self.state.log.lock().unwrap().iter() {
            *out.entry(method.clone()).or_insert(0) += 1;
        }
        out
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl State {
    fn rule(&self, method: &str, path: &str) -> Option<&Value> {
        self.log.lock().unwrap().push(method.to_owned());
        let mut matches = self.matches.lock().unwrap();
        let mut due = None;
        for (rule, count) in self.rules.iter().zip(matches.iter_mut()) {
            let wanted = |field: &str| rule[field].as_str().unwrap_or_default();
            if !matches!(wanted("method"), "" | "*") && wanted("method") != method || !path.contains(wanted("path")) {
                continue;
            }
            *count += 1;
            if rule["nth"].as_u64().is_none_or(|nth| nth == *count) {
                due = due.or(Some(rule));
            }
        }
        due
    }

    async fn handle(&self, request: Request<Incoming>) -> Result<Answer, Failed> {
        let rule = self.rule(request.method().as_str(), request.uri().path()).unwrap_or(&Value::Null);
        let action = rule["action"].as_str().unwrap_or_default();
        let is_head = request.method() == Method::HEAD;
        let (head, body) = request.into_parts();
        let body = body.collect().await?.to_bytes();
        match action {
            "drop" => return Err("dropped".into()),
            "delay" => tokio::time::sleep(Duration::from_millis(rule["delayMs"].as_u64().unwrap())).await,
            "respond" => {
                let mut answer = Response::builder().status(rule["status"].as_u64().unwrap() as u16);
                for (name, value) in rule["headers"].as_object().into_iter().flatten() {
                    answer = answer.header(name, value.as_str().unwrap());
                }
                let body = if is_head { "" } else { rule["body"].as_str().unwrap_or_default() };
                return Ok(answer.body(full(body.to_owned()))?);
            }
            _ => {}
        }
        let stream = TcpStream::connect(&self.target).await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        let answer = sender.send_request(Request::from_parts(head, full(body))).await?;
        let (head, body) = answer.into_parts();
        if action == "drop-response" {
            body.collect().await?;
            return Err("the answer is lost".into());
        }
        let body = match action {
            "truncate" => {
                let part = body.collect().await?.to_bytes().slice(..rule["bytes"].as_u64().unwrap() as usize);
                let pieces = stream::iter([Ok(Frame::data(part))]);
                // The part has to leave before the connection breaks.
                let cut = stream::once(async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Err(Failed::from("cut off"))
                });
                StreamBody::new(pieces.chain(cut)).boxed_unsync()
            }
            "corrupt" => {
                let mut bytes = body.collect().await?.to_bytes().to_vec();
                bytes[rule["offset"].as_u64().unwrap() as usize] ^= 1;
                full(bytes)
            }
            _ => body.map_err(Failed::from).boxed_unsync(),
        };
        Ok(Response::from_parts(head, body))
    }
}
