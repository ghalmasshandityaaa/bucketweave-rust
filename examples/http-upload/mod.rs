//! Lets a browser upload straight to a provider, with an authenticated user bound to the ticket
//! through the caller scope.
//!
//! `uploads.rs` holds the two server steps, `app.rs` the HTTP binding (axum) and `index.html` the
//! page. Your application replaces the sessions, the list of what is allowed and, with another web
//! framework, `app.rs`.

mod app;
mod uploads;

pub use app::{Session, SessionOf, cors_rule, router};
pub use uploads::{ALLOWED, Refused, Stored, complete_upload, create_upload};
