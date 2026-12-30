//! Imports objects that other systems announce: persist first, acknowledge afterwards.
//!
//! This file has the one command and the one decision; every other file only translates a source into
//! it, so take the ones you need. Your application replaces the client, the dead-letter sink, the
//! fetcher for references and the connection code of its source.
//!
//! A message delivered twice stores once: the idempotency token is made from its source and message
//! id. The catalog keeps the token of a stored object for 7 days, so no source may redeliver later
//! than that.
//!
//! The consumers run until something fails. Drop the future to stop one: what it had not acknowledged
//! comes again.

pub mod database;
pub mod kafka;
pub mod mqtt;
pub mod nats;
pub mod rabbitmq;
pub mod redis_streams;
pub mod signed_webhook;
pub mod sqs;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bucketweave::ports::{BoxFuture, UploadStream};
use bucketweave::{Body, Client, Code, Error, NativeError, PutOptions};
use serde::Deserialize;
use std::fmt;
use std::sync::Arc;

/// What a source has to do with a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Outcome {
    /// Persisted, now or by an earlier delivery: acknowledge.
    Done,
    /// Not known to be persisted: do not acknowledge, let it come again.
    Retry,
    /// Can never be stored: hand it to the dead-letter sink, then acknowledge.
    Poison,
}

/// The error of a fetcher for a reference that it will never open.
#[derive(Debug)]
pub struct Rejected;

impl fmt::Display for Rejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the reference is not accepted")
    }
}

impl std::error::Error for Rejected {}

/// Where the content of an object is.
#[derive(Clone, Debug)]
pub enum Content {
    Data(Vec<u8>),
    /// What the fetcher opens. It may be a signed URL, so do not log it.
    Reference(String),
}

/// One object to store.
#[derive(Clone, Debug)]
pub struct Command {
    pub source: String,
    pub message_id: String,
    pub key: String,
    pub size: u64,
    pub content: Content,
    pub content_type: Option<String>,
    pub sha256: Option<String>,
}

/// The JSON form that the sources share.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Announced {
    id: Option<String>,
    key: String,
    size: u64,
    /// Base64.
    data: Option<String>,
    reference: Option<String>,
    content_type: Option<String>,
    sha256: Option<String>,
}

/// Reads the JSON form that the sources share: `key`, `size`, `data` (base64) or `reference`, and
/// optionally `id`, `contentType` and `sha256`. The id of the producer wins over that of the
/// transport, so it survives a second publish. `None` can never be imported.
pub fn decode(source: &str, payload: &[u8], message_id: &str) -> Option<Command> {
    let found: Announced = serde_json::from_slice(payload).ok()?;
    let content = match (found.data, found.reference) {
        (Some(data), None) => Content::Data(STANDARD.decode(data).ok()?),
        (None, Some(reference)) => Content::Reference(reference),
        _ => return None,
    };
    Some(Command {
        source: source.to_owned(),
        message_id: found.id.unwrap_or_else(|| message_id.to_owned()),
        key: found.key,
        size: found.size,
        content,
        content_type: found.content_type,
        sha256: found.sha256,
    })
}

/// Keeps a message for a person to look at.
pub trait DeadLetters: Send + Sync {
    /// An error means that it could not.
    fn keep<'a>(
        &'a self,
        source: &'a str,
        payload: &'a [u8],
        message_id: &'a str,
    ) -> BoxFuture<'a, Result<(), NativeError>>;
}

/// Opens a reference.
pub type Fetch = Arc<dyn Fn(String) -> BoxFuture<'static, Result<UploadStream, NativeError>> + Send + Sync>;

/// Shared by the sources of a process.
#[derive(Clone)]
pub struct Ingress {
    pub client: Client,
    pub dead_letters: Arc<dyn DeadLetters>,
    /// References come from outside, so never open just any URL. Without it none is accepted.
    pub fetch: Option<Fetch>,
}

/// Whether the same message gets the same answer again.
fn is_final(error: &Error) -> bool {
    if let Some(native) = error.native() {
        // Something else failed below it, unless the fetcher said that it will never do.
        return native.is::<Rejected>();
    }
    let too_large = !error.reasons().is_empty() && error.reasons().values().all(|why| why == "OBJECT_TOO_LARGE");
    // CONFLICT and CONTENT_CHECK_FAILED end the operation of the token, so another delivery could only
    // fail the same way.
    let about_the_message = matches!(
        error.code(),
        Code::Conflict
            | Code::ContentCheckFailed
            | Code::ContentRejected
            | Code::IdempotencyMismatch
            | Code::Integrity
            | Code::InvalidArgument
            | Code::LengthRequired
    );
    too_large || about_the_message
}

impl Ingress {
    /// Stores the object of a command.
    pub async fn handle(&self, command: Command) -> Outcome {
        if command.source.is_empty() || command.message_id.is_empty() {
            return Outcome::Poison;
        }
        let body = match (command.content, &self.fetch) {
            (Content::Data(data), _) if data.len() as u64 != command.size => return Outcome::Poison,
            (Content::Data(data), _) => Body::bytes(data),
            (Content::Reference(_), None) => return Outcome::Poison,
            (Content::Reference(reference), Some(fetch)) => {
                let fetch = fetch.clone();
                Body::factory(command.size, move || fetch(reference.clone()))
            }
        };
        // A JSON array cannot be read two ways, unlike two texts joined by a separator.
        let token = serde_json::json!([command.source, command.message_id]).to_string();
        let options = PutOptions {
            content_type: command.content_type,
            sha256: command.sha256,
            idempotency_token: Some(token),
            ..Default::default()
        };
        match self.client.put(&command.key, body, options).await {
            Ok(_) => Outcome::Done,
            Err(error) => {
                // Only the code: the text of what is below it can hold a signed URL.
                eprintln!("import from {} failed: {}", command.source, error.code().as_str());
                if is_final(&error) { Outcome::Poison } else { Outcome::Retry }
            }
        }
    }

    /// Decodes and handles a message. For sources whose broker keeps poison itself; the others call
    /// [`Ingress::receive`].
    pub async fn judge(&self, source: &str, payload: &[u8], message_id: &str) -> Outcome {
        match decode(source, payload, message_id) {
            Some(command) => self.handle(command).await,
            None => Outcome::Poison,
        }
    }

    /// The same, and gives poison to the sink: it says `Poison` only once the sink has it.
    pub async fn receive(&self, source: &str, payload: &[u8], message_id: &str) -> Outcome {
        let outcome = self.judge(source, payload, message_id).await;
        if outcome == Outcome::Poison && self.dead_letters.keep(source, payload, message_id).await.is_err() {
            eprintln!("the dead-letter sink for {source} failed");
            return Outcome::Retry;
        }
        outcome
    }
}
