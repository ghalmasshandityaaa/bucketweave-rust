//! Headers of a presigned upload (SPEC section 11).

use super::json::unhex32;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use std::collections::BTreeMap;

/// Blocks a copy source that a ticket holder adds: no object has this ETag.
pub(crate) const COPY_GUARD: (&str, &str) = ("x-amz-copy-source-if-match", "\"bw-never\"");
pub(crate) const CHECKSUM: &str = "x-amz-checksum-sha256";

pub(crate) fn checksum_base64(sha256: &str) -> Option<String> {
    unhex32(sha256).map(|bytes| STANDARD.encode(bytes))
}

/// The headers the client must send. The length is signed too, but a browser sets it itself.
pub(crate) fn headers(
    headers_enforced: bool,
    checksums: bool,
    content_type: &str,
    sha256: Option<&str>,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::from([("content-type".to_owned(), content_type.to_owned())]);
    if let Some(checksum) = sha256.filter(|_| checksums).and_then(checksum_base64) {
        out.insert(CHECKSUM.to_owned(), checksum);
    }
    if !headers_enforced {
        out.insert(COPY_GUARD.0.to_owned(), COPY_GUARD.1.to_owned());
    }
    out
}
