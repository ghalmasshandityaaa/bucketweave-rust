use super::uploads::{Refused, complete_upload, create_upload};
use axum::Router;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, FromRequestParts, Path, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{Html, IntoResponse, Json, Response};
use axum::routing::{get, post};
use bucketweave::Client;
use bucketweave::ports::CorsRule;
use serde::Serialize;
use serde_json::json;
use std::sync::Arc;
use subtle::ConstantTimeEq;

const MAX_REQUEST: usize = 1024;

/// An authenticated user. The token is random and made with the session.
#[derive(Clone, Debug)]
pub struct Session {
    pub user: String,
    pub csrf_token: String,
}

/// Looks up the session of a request, for example by its cookie.
pub type SessionOf = Arc<dyn Fn(&HeaderMap) -> Option<Session> + Send + Sync>;

#[derive(Clone)]
struct App {
    client: Client,
    session_of: SessionOf,
}

/// What the bucket has to allow. Set it once, with a client that may administrate it:
/// `client.admin().set_cors(provider_id, &[cors_rule("https://app.example")])`.
pub fn cors_rule(origin: &str) -> CorsRule {
    CorsRule {
        origins: vec![origin.to_owned()],
        methods: vec!["PUT".to_owned()],
        headers: vec!["content-type".to_owned(), "x-amz-copy-source-if-match".to_owned()],
        max_age_seconds: 3600,
    }
}

/// Serves `GET /` (the page), `GET /session` (the CSRF token), `POST /uploads` and
/// `POST /uploads/{id}/complete`. The browser itself sends the file to the provider, so the bucket
/// needs [`cors_rule`].
///
/// Serve this behind HTTPS, with a session cookie that is `HttpOnly`, `Secure` and `SameSite=Lax`.
pub fn router(client: Client, session_of: SessionOf) -> Router {
    Router::new()
        .route("/", get(page))
        .route("/session", get(session))
        .route("/uploads", post(create))
        .route("/uploads/{id}/complete", post(complete))
        .layer(DefaultBodyLimit::max(MAX_REQUEST))
        .with_state(App { client, session_of })
}

async fn page() -> impl IntoResponse {
    ([(header::CONTENT_SECURITY_POLICY, "frame-ancestors 'none'")], Html(include_str!("index.html")))
}

async fn session(session: Session) -> Response {
    answer(StatusCode::OK, json!({ "csrfToken": session.csrf_token }))
}

async fn create(
    State(app): State<App>,
    session: Session,
    body: Result<Bytes, BytesRejection>,
) -> Result<Response, Refused> {
    let body = body.map_err(|error| Refused(error.status(), "INVALID_ARGUMENT"))?;
    Ok(answer(StatusCode::CREATED, create_upload(&app.client, &session.user, &body).await?))
}

async fn complete(
    State(app): State<App>,
    session: Session,
    Path(upload_id): Path<String>,
) -> Result<Response, Refused> {
    Ok(answer(StatusCode::OK, complete_upload(&app.client, &session.user, &upload_id).await?))
}

/// The checks that every step needs.
impl FromRequestParts<App> for Session {
    type Rejection = Refused;

    async fn from_request_parts(parts: &mut Parts, app: &App) -> Result<Self, Refused> {
        let session = (app.session_of)(&parts.headers);
        let session = session.ok_or(Refused(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"))?;
        let given = parts.headers.get("x-csrf-token").map_or(&[][..], |value| value.as_bytes());
        if parts.method == Method::POST && !bool::from(given.ct_eq(session.csrf_token.as_bytes())) {
            return Err(Refused(StatusCode::FORBIDDEN, "CSRF"));
        }
        Ok(session)
    }
}

fn answer(status: StatusCode, value: impl Serialize) -> Response {
    let headers = [(header::CACHE_CONTROL, "no-store"), (header::X_CONTENT_TYPE_OPTIONS, "nosniff")];
    (status, headers, Json(value)).into_response()
}

impl IntoResponse for Refused {
    fn into_response(self) -> Response {
        answer(self.0, json!({ "error": self.1 }))
    }
}
