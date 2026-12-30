//! A webhook with a signature over the exact body.

use super::{Ingress, Outcome};
use crate::Clock;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use bucketweave::webhook;

#[derive(Clone)]
struct Receiver {
    ingress: Ingress,
    source: String,
    secret: String,
    now: Clock,
}

/// `POST /` answers 2xx only once the object is persisted.
///
/// The sender puts a unique id into the body, sends again after anything but 2xx and 422, and signs
/// every attempt anew. Give each sender a secret and a source of its own, and the server a timeout for
/// reading requests.
pub fn router(ingress: Ingress, source: &str, secret: &str, max_body: usize, now: Clock) -> Router {
    Router::new().route("/", post(receive)).layer(DefaultBodyLimit::max(max_body)).with_state(Receiver {
        ingress,
        source: source.to_owned(),
        secret: secret.to_owned(),
        now,
    })
}

async fn receive(State(to): State<Receiver>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let signature = headers.get(webhook::HEADER).and_then(|value| value.to_str().ok()).unwrap_or_default();
    if !webhook::verify(&to.secret, &body, signature, (to.now)()) {
        return StatusCode::UNAUTHORIZED;
    }
    match to.ingress.receive(&to.source, &body, "").await {
        Outcome::Done => StatusCode::OK,
        Outcome::Retry => StatusCode::SERVICE_UNAVAILABLE,
        Outcome::Poison => StatusCode::UNPROCESSABLE_ENTITY,
    }
}
