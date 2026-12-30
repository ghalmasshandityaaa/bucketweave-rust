//! Direct uploads and maintenance as functions, with the catalog in Postgres.
//!
//! ```ignore
//! static FUNCTION: LazyLock<Function> = LazyLock::new(|| Function::new(&url, config(), session_of(), secret));
//!
//! async fn uploads(request: Request) -> Response { FUNCTION.uploads(request).await }
//! async fn cron(request: Request) -> Response { FUNCTION.cron(request.headers()).await } // from a timer
//! ```
//!
//! A static keeps the client while an instance is warm. The tables are made by a deploy step that
//! calls [`migrate`]; a function only checks them. The requests are those of the example http-upload.

use crate::http_upload::{Refused, SessionOf, router};
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use bucketweave::{Client, Config, Database, MaintenanceOptions, Migrations};
use serde::Serialize;
use serde_json::json;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::sync::OnceCell;
use tower::ServiceExt;

/// Below the limit of the platform.
const CRON_LIMIT: Duration = Duration::from_secs(50);
/// For opening, reporting and returning.
const RESERVE: Duration = Duration::from_secs(5);

/// The client of one instance.
pub struct Function {
    config: Config,
    session_of: SessionOf,
    secret: String,
    client: OnceCell<Client>,
}

/// The deploy step.
pub async fn migrate(database_url: &str, config: Config) -> bucketweave::Result<()> {
    Client::migrate(&config.database(Database::Url(database_url.to_owned())), None).await
}

impl Function {
    /// Does nothing yet: the client is opened by the first request. `secret` protects
    /// [`Function::cron`].
    pub fn new(database_url: &str, config: Config, session_of: SessionOf, secret: impl Into<String>) -> Self {
        let config = config.database(Database::Url(database_url.to_owned())).migrations(Migrations::Manual);
        Function { config, session_of, secret: secret.into(), client: OnceCell::new() }
    }

    /// One client. After a failure the next request tries again.
    async fn open(&self) -> Result<&Client, Refused> {
        let opened = self.client.get_or_try_init(|| Client::open(self.config.clone())).await;
        opened.map_err(|_| Refused(StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE"))
    }

    pub async fn uploads(&self, request: Request) -> Response {
        match self.open().await {
            Ok(client) => {
                let Ok(answer) = router(client.clone(), self.session_of.clone()).oneshot(request).await;
                answer
            }
            Err(refused) => refused.into_response(),
        }
    }

    /// Does the due maintenance within the time that the platform gives.
    pub async fn cron(&self, headers: &HeaderMap) -> Response {
        let started = Instant::now();
        let given = headers.get(header::AUTHORIZATION).map_or(&[][..], |value| value.as_bytes());
        let wanted = format!("Bearer {}", self.secret);
        if self.secret.is_empty() || !bool::from(given.ct_eq(wanted.as_bytes())) {
            return Refused(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED").into_response();
        }
        let client = match tokio::time::timeout(CRON_LIMIT - RESERVE, self.open()).await {
            Ok(Ok(client)) => client,
            Ok(Err(refused)) => return refused.into_response(),
            Err(_) => return reply(json!({ "skipped": "not enough time left" })),
        };
        // Nothing new starts after `max_time`; what runs then has the reserve. One at a time: one
        // connection.
        let max_time = CRON_LIMIT.saturating_sub(RESERVE + started.elapsed());
        let options = MaintenanceOptions { max_time, concurrency: 1, ..Default::default() };
        match client.run_maintenance(options).await {
            Ok(report) => reply(report),
            Err(error) => Refused::from(error).into_response(),
        }
    }

    /// For platforms that tell when an instance ends.
    pub async fn close(&self) {
        if let Some(client) = self.client.get() {
            client.close().await;
        }
    }
}

fn reply(value: impl Serialize) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response()
}
