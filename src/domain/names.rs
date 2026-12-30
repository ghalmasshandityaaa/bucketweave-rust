//! Keys, identifiers, physical keys and target fingerprints (SPEC section 2).

use super::json::{hex, sha256_hex};

pub(crate) const DEFAULT_PREFIX: &str = "bw1";

fn is_name(text: &str, extra: &[u8]) -> bool {
    let bytes = text.as_bytes();
    let first = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    (1..=63).contains(&bytes.len())
        && bytes.first().is_some_and(first)
        && bytes.iter().all(|b| first(b) || extra.contains(b))
}

/// Only what a URL cannot hold as one segment is refused; the rest is for the provider to decide.
pub(crate) fn is_bucket(value: &str) -> bool {
    (1..=255).contains(&value.len())
        && !matches!(value, "." | "..")
        && value.bytes().all(|b| b > b' ' && b != 0x7f && b != b'/')
}

pub(crate) fn is_namespace(text: &str) -> bool {
    is_name(text, b"._-")
}

/// Provider id, pool, billing group or domain.
pub(crate) fn is_identifier(text: &str) -> bool {
    is_name(text, b"_-")
}

pub(crate) fn is_key(text: &str) -> bool {
    (1..=1024).contains(&text.len()) && !text.contains(['\0', char::MAX])
}

pub(crate) fn is_managed_prefix(text: &str) -> bool {
    text.len() <= 128
        && text.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && text.bytes().all(|b| b.is_ascii_alphanumeric() || b"._/-".contains(&b))
        && text.split('/').all(|segment| !matches!(segment, "" | "." | ".."))
}

/// Whether it can be one of [`random_id`].
pub(crate) fn is_id(text: &str) -> bool {
    text.len() == 32 && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// 16 bytes from the operating system as 32 lowercase hex characters.
pub(crate) fn random_id() -> String {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("the operating system has a random source");
    hex(&bytes)
}

pub(crate) fn published_key(prefix: &str, generation: &str) -> String {
    format!("{prefix}/g/{generation}")
}

pub(crate) fn staging_key(prefix: &str, transfer_id: &str) -> String {
    format!("{prefix}/s/{transfer_id}")
}

/// The managed prefix of a key that looks like one of [`published_key`] or [`staging_key`].
fn prefix_of(key: &str) -> Option<&str> {
    let (rest, id) = key.rsplit_once('/')?;
    let prefix = rest.strip_suffix("/g").or_else(|| rest.strip_suffix("/s"))?;
    (is_id(id) && !prefix.is_empty()).then_some(prefix)
}

/// How `scan` marks an upstream key, and whether another key or another prefix has it, perhaps in
/// another database. `has_row`: a row of the catalog names it.
pub(crate) fn upstream_kind(key: &str, managed_prefix: &str, has_row: bool) -> (&'static str, bool) {
    let owner = prefix_of(key);
    let is_below = key.strip_prefix(managed_prefix).is_some_and(|rest| rest.starts_with('/'));
    let kind = match has_row {
        true => "managed",
        false if owner.is_some() || is_below => "foreign",
        false => "external",
    };
    (kind, has_row || owner.is_some_and(|owner| owner != managed_prefix))
}

/// Whether two managed prefixes are equal or one contains the other.
pub(crate) fn prefixes_overlap(a: &str, b: &str) -> bool {
    let inside = |outer: &str, inner: &str| {
        inner.strip_prefix(outer).is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    inside(a, b) || inside(b, a)
}

/// The endpoint as it goes into the fingerprint, or `None` when it is malformed.
pub(crate) fn normalise_endpoint(endpoint: &str) -> Option<String> {
    let (scheme, rest) = endpoint.split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme.is_empty()
        || !scheme.bytes().all(|b| b.is_ascii_alphanumeric() || b"+.-".contains(&b))
        || endpoint.bytes().any(|b| b <= b' ' || b == 0x7f || b"?#\\".contains(&b))
    {
        return None;
    }
    let (host, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    if host.contains('@') {
        return None;
    }
    let mut host = host.to_ascii_lowercase();
    let default_port = match scheme.as_str() {
        "http" => ":80",
        "https" => ":443",
        _ => "",
    };
    if !default_port.is_empty() && host.ends_with(default_port) {
        host.truncate(host.len() - default_port.len());
        if host.ends_with(default_port) {
            return None;
        }
    }
    if host.is_empty() && scheme != "file" {
        return None;
    }
    let port = host.rsplit_once(':').filter(|(_, port)| !port.contains(']'));
    if port.is_some_and(|(name, port)| name.is_empty() || port.parse::<u16>().is_err()) {
        return None;
    }
    let path = path.trim_end_matches('/');
    Some(format!("{scheme}://{host}{path}"))
}

pub(crate) fn fingerprint(driver: &str, endpoint: &str, region: &str, bucket: &str, prefix: &str) -> String {
    sha256_hex(format!("bwfp1\n{driver}\n{endpoint}\n{region}\n{bucket}\n{prefix}"))
}

/// The bucket of a target, whatever is kept in it. Many stores ignore the region, so it is left out.
pub(crate) fn place(driver: &str, endpoint: &str, bucket: &str) -> String {
    sha256_hex(format!("bwpl1\n{driver}\n{endpoint}\n{bucket}"))
}
