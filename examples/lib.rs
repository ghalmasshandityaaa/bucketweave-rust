//! Runnable examples for `bucketweave`. Each one uses the public API of the library only: copy the
//! directory that you need into your application.

pub mod authorization;
#[path = "content-scan/mod.rs"]
pub mod content_scan;
#[path = "http-upload/mod.rs"]
pub mod http_upload;
pub mod ingress;
pub mod notifications;
pub mod serverless;
#[path = "share-link/mod.rs"]
pub mod share_link;

/// Milliseconds since the epoch. A function, so that a test can give another one.
pub type Clock = std::sync::Arc<dyn Fn() -> i64 + Send + Sync>;

/// The clock of the system.
pub fn system_clock() -> Clock {
    std::sync::Arc::new(|| {
        let now = std::time::UNIX_EPOCH.elapsed().unwrap_or_default();
        now.as_millis() as i64
    })
}
