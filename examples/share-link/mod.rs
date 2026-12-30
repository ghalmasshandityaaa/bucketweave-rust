//! Share links of the application's own: an opaque token that streams one generation of an object
//! through the server.
//!
//! Only the SHA-256 of a token is stored, in a table of this example (SQLite). The creator is
//! authorised again at every redemption, so the client needs an authorizer; its principal is the id
//! of the creator.
//!
//! Your application replaces the table with one in its own database. The token is a credential: keep
//! it out of access logs.

use crate::Clock;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use bucketweave::{Client, Error, GetOptions, Object};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::fmt;
use std::time::Duration;

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS share_links (
  token_hash TEXT PRIMARY KEY, key TEXT NOT NULL, generation TEXT NOT NULL, creator TEXT NOT NULL,
  expires_at INTEGER NOT NULL, max_uses INTEGER NOT NULL, uses INTEGER NOT NULL DEFAULT 0,
  revoked INTEGER NOT NULL DEFAULT 0)";

/// One statement, so of many at the same time only as many win as uses are left.
const CLAIM: &str = "UPDATE share_links SET uses = uses + 1
  WHERE token_hash = ? AND revoked = 0 AND expires_at > ? AND uses < max_uses
  RETURNING key, generation, creator";

/// Why a link did not work.
#[derive(Debug)]
pub enum LinkError {
    /// Unknown, expired, revoked or used up. The caller is not told which.
    NoLink,
    /// The creator may not read the object any more, it was replaced or deleted, or the provider
    /// failed.
    Library(Error),
    /// The table of the links.
    Database(sqlx::Error),
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LinkError::NoLink => f.write_str("no such link"),
            LinkError::Library(error) => error.fmt(f),
            LinkError::Database(_) => f.write_str("the table of the links failed"),
        }
    }
}

impl std::error::Error for LinkError {}

impl From<Error> for LinkError {
    fn from(error: Error) -> Self {
        LinkError::Library(error)
    }
}

impl From<sqlx::Error> for LinkError {
    fn from(error: sqlx::Error) -> Self {
        LinkError::Database(error)
    }
}

/// A new link. The id names it for [`Links::revoke`] and cannot be redeemed; the token is the secret
/// part.
pub struct Link {
    pub id: String,
    pub token: String,
}

/// Keeps the links in a table.
#[derive(Clone)]
pub struct Links {
    client: Client,
    db: SqlitePool,
    now: Clock,
}

fn hash(token: &str) -> String {
    Sha256::digest(token).iter().map(|byte| format!("{byte:02x}")).collect()
}

impl Links {
    /// Makes the table if it is missing.
    pub async fn new(client: Client, db: SqlitePool, now: Clock) -> Result<Self, LinkError> {
        sqlx::query(SCHEMA).execute(&db).await?;
        Ok(Links { client, db, now })
    }

    fn as_user(&self, creator: &str) -> Client {
        self.client.for_principal(creator, Default::default())
    }

    /// Makes a link to the object as it is now. `creator` is your authenticated user, who has to be
    /// allowed to read it.
    pub async fn create(&self, key: &str, creator: &str, life: Duration, uses: u32) -> Result<Link, LinkError> {
        let info = self.as_user(creator).head(key).await?;
        // 244 random bits.
        let token = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
        let link = Link { id: hash(&token), token };
        let expires_at = (self.now)() + life.as_millis() as i64;
        sqlx::query(
            "INSERT INTO share_links (token_hash, key, generation, creator, expires_at, max_uses) \
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&link.id)
        .bind(key)
        .bind(info.generation)
        .bind(creator)
        .bind(expires_at)
        .bind(uses)
        .execute(&self.db)
        .await?;
        Ok(link)
    }

    /// Ends a link. `false` when this creator has no such link.
    pub async fn revoke(&self, id: &str, creator: &str) -> Result<bool, LinkError> {
        let sql = "UPDATE share_links SET revoked = 1 WHERE token_hash = ? AND creator = ?";
        let done = sqlx::query(sql).bind(id).bind(creator).execute(&self.db).await?;
        Ok(done.rows_affected() > 0)
    }

    /// Uses the link once and opens the object. Only a failure that may pass gives the use back.
    pub async fn redeem(&self, token: &str) -> Result<Object, LinkError> {
        let id = hash(token);
        let claimed: Option<(String, String, String)> =
            sqlx::query_as(CLAIM).bind(&id).bind((self.now)()).fetch_optional(&self.db).await?;
        let (key, generation, creator) = claimed.ok_or(LinkError::NoLink)?;
        let options = GetOptions { if_generation: Some(generation), ..Default::default() };
        let opened = self.as_user(&creator).get(&key, options).await;
        if opened.as_ref().is_err_and(Error::retryable) {
            sqlx::query("UPDATE share_links SET uses = uses - 1 WHERE token_hash = ?")
                .bind(&id)
                .execute(&self.db)
                .await?;
        }
        Ok(opened?)
    }

    /// Serves `GET /{token}`.
    pub fn router(self) -> Router {
        Router::new().route("/{token}", any(serve)).with_state(self)
    }
}

/// Does not say why a link does not work.
async fn serve(State(links): State<Links>, method: Method, Path(token): Path<String>) -> Response {
    let headers = [(header::CACHE_CONTROL, "no-store"), (header::REFERRER_POLICY, "no-referrer")];
    // `get` of axum would take HEAD as well, and that of a link scanner must not redeem.
    if method != Method::GET {
        return (StatusCode::METHOD_NOT_ALLOWED, headers, [(header::ALLOW, "GET")]).into_response();
    }
    // A task of its own: the visitor may go away, and a use that failed has to come back all the same.
    let object = match tokio::spawn(async move { links.redeem(&token).await }).await {
        Ok(Ok(object)) => object,
        Ok(Err(LinkError::NoLink)) => return (StatusCode::NOT_FOUND, headers).into_response(),
        Ok(Err(LinkError::Library(error))) if !error.retryable() => {
            return (StatusCode::NOT_FOUND, headers).into_response();
        }
        _ => return (StatusCode::SERVICE_UNAVAILABLE, headers).into_response(),
    };
    let name = object.info.key.rsplit('/').next().unwrap_or_default();
    let name = format!("attachment; filename*=UTF-8''{}", utf8_percent_encode(name, NON_ALPHANUMERIC));
    let content = [
        (header::CONTENT_TYPE, object.info.content_type.clone()),
        (header::CONTENT_LENGTH, object.body.size().to_string()),
        (header::CONTENT_DISPOSITION, name),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
    ];
    // An error in the stream breaks the connection, so a short file is not taken for a whole one.
    (headers, content, Body::from_stream(object.body)).into_response()
}
