//! List cursors and pages (SPEC section 10).

use super::json::canonical;
use crate::error::{Code, Error, Result};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};

pub(crate) fn encode_cursor(namespace: &str, prefix: &str, delimiter: &str, after: &str) -> String {
    URL_SAFE_NO_PAD.encode(canonical(&json!({
        "a": after, "d": delimiter, "n": namespace, "p": prefix, "v": 1,
    })))
}

/// The position in a cursor. It is valid only when it encodes to the same text for this request.
pub(crate) fn decode_cursor(cursor: &str, namespace: &str, prefix: &str, delimiter: &str) -> Result<String> {
    URL_SAFE_NO_PAD
        .decode(cursor)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|value| Some(value.get("a")?.as_str()?.to_owned()))
        .filter(|after| encode_cursor(namespace, prefix, delimiter, after) == cursor)
        .ok_or_else(|| Error::new(Code::InvalidCursor))
}

/// Keys per page: 100 unless asked, 1 to 1000.
pub(crate) fn page_limit(limit: Option<u32>) -> Result<usize> {
    match limit.unwrap_or(100) {
        limit @ 1..=1000 => Ok(limit as usize),
        _ => Err(Error::argument("limit")),
    }
}

/// What to do with a key offered to a page.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Offer {
    /// It is on the page.
    Take,
    /// It belongs to a common prefix that is already on the page.
    Folded,
    /// The page is complete.
    Stop,
}

/// Collects one page from keys in byte order.
pub(crate) struct Page<'a> {
    prefix: &'a str,
    delimiter: &'a str,
    limit: usize,
    count: usize,
    /// Where to go on reading.
    pub(crate) after: Option<String>,
    pub(crate) prefixes: Vec<String>,
    pub(crate) more: bool,
}

impl<'a> Page<'a> {
    pub(crate) fn new(prefix: &'a str, delimiter: &'a str, limit: usize, after: Option<String>) -> Self {
        Page { prefix, delimiter, limit, count: 0, after, prefixes: Vec::new(), more: false }
    }

    pub(crate) fn offer(&mut self, key: &str) -> Offer {
        let Some(rest) = key.strip_prefix(self.prefix) else {
            return Offer::Stop;
        };
        let common = (!self.delimiter.is_empty())
            .then(|| rest.find(self.delimiter))
            .flatten()
            .map(|at| &key[..self.prefix.len() + at + self.delimiter.len()]);
        if common.is_some() && self.prefixes.last().map(String::as_str) == common {
            return Offer::Folded;
        }
        if self.count == self.limit {
            self.more = true;
            return Offer::Stop;
        }
        self.count += 1;
        match common {
            Some(common) => {
                self.prefixes.push(common.to_owned());
                self.after = Some(format!("{common}{}", char::MAX));
                Offer::Folded
            }
            None => {
                self.after = Some(key.to_owned());
                Offer::Take
            }
        }
    }
}
