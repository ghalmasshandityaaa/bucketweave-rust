use axum::http::StatusCode;
use bucketweave::{Client, Code, Error, PresignPutOptions, UploadTicket};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};

/// Content types and their largest size in bytes. Replace it with what your application accepts.
pub const ALLOWED: [(&str, u64); 3] = [("image/png", 5 << 20), ("image/jpeg", 5 << 20), ("application/pdf", 20 << 20)];

/// The HTTP status and the stable code of a failure. Nothing else of it goes to the browser.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused(pub StatusCode, pub &'static str);

impl From<Error> for Refused {
    fn from(error: Error) -> Self {
        let status = match error.code() {
            Code::AccessDenied => StatusCode::FORBIDDEN,
            Code::NotFound => StatusCode::NOT_FOUND,
            Code::NotUploaded | Code::Conflict | Code::InProgress => StatusCode::CONFLICT,
            Code::Expired => StatusCode::GONE,
            Code::Integrity | Code::ContentRejected => StatusCode::UNPROCESSABLE_ENTITY,
            _ if error.retryable() => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Refused(status, error.code().as_str())
    }
}

/// A client for the calls of one user. The user id has to come from your authentication, never from
/// the request.
fn scoped(client: &Client, user: &str) -> (Client, String) {
    (client.for_principal(user, Default::default()), format!("user:{user}"))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Asked {
    size: u64,
    content_type: String,
}

/// Makes a ticket for `{"size": ..., "contentType": ...}`. The server chooses the key, below the
/// prefix of the user.
pub async fn create_upload(client: &Client, user: &str, body: &[u8]) -> Result<UploadTicket, Refused> {
    let invalid = Refused(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");
    let asked: Asked = serde_json::from_slice(body).map_err(|_| invalid)?;
    let allowed = ALLOWED.iter().find(|(content_type, _)| *content_type == asked.content_type);
    let (_, most) = allowed.ok_or(Refused(StatusCode::UNSUPPORTED_MEDIA_TYPE, "INVALID_ARGUMENT"))?;
    if asked.size < 1 || asked.size > *most {
        return Err(invalid);
    }
    let (client, scope) = scoped(client, user);
    let key = format!("users/{}/{}", utf8_percent_encode(user, NON_ALPHANUMERIC), uuid::Uuid::new_v4());
    let options = PresignPutOptions {
        size: asked.size,
        content_type: Some(asked.content_type),
        caller_scope: Some(scope),
        ..Default::default()
    };
    Ok(client.presign_put(&key, options).await?)
}

/// What the browser learns about its file.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Stored {
    pub key: String,
    pub size: u64,
    pub content_type: String,
    pub generation: String,
}

/// Publishes what arrived. The answer comes from the receipt; nothing that the browser says about
/// its upload is used.
pub async fn complete_upload(client: &Client, user: &str, upload_id: &str) -> Result<Stored, Refused> {
    let (client, scope) = scoped(client, user);
    let receipt = client.complete_upload(upload_id, Some(&scope)).await?;
    Ok(Stored {
        key: receipt.key,
        size: receipt.size,
        content_type: receipt.content_type,
        generation: receipt.generation,
    })
}
