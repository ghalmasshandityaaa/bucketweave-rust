//! Signed webhooks: the header `bw-signature: t=<ms>,v1=<hex>`, an HMAC-SHA256 over the time and
//! the exact body. The same in every BucketWeave engine.

use crate::domain::json::{hex, unhex32};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::time::Duration;

/// Name of the header.
pub const HEADER: &str = "bw-signature";
/// How old, or how far ahead, a signature may be.
pub const TOLERANCE: Duration = Duration::from_secs(300);

fn mac(secret: &str, body: &[u8], at_ms: i64) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes a key of any length");
    mac.update(format!("{at_ms}.").as_bytes());
    mac.update(body);
    mac
}

/// The value of the header for exactly this body, signed at `now_ms`, ms since the epoch.
pub fn sign(secret: &str, body: &[u8], now_ms: i64) -> String {
    format!("t={now_ms},v1={}", hex(&mac(secret, body, now_ms).finalize().into_bytes()))
}

/// Whether the holder of the secret sent exactly this body, not long ago.
///
/// Within [`TOLERANCE`] a request can be sent again, so also remember the id of the event.
pub fn verify(secret: &str, body: &[u8], header: &str, now_ms: i64) -> bool {
    let Some((time, signature)) = header.strip_prefix("t=").and_then(|rest| rest.split_once(",v1=")) else {
        return false;
    };
    if time.is_empty() || time.len() > 15 || !time.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let (Ok(at), Some(signature)) = (time.parse::<i64>(), unhex32(signature)) else {
        return false;
    };
    let near = now_ms.abs_diff(at) <= TOLERANCE.as_millis() as u64;
    // Compares in constant time.
    near && mac(secret, body, at).verify_slice(&signature).is_ok()
}
