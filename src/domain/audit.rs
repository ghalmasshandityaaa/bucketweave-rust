//! The audit chain: every row holds the hash of the one before it (SPEC section 16).

use super::json::{canonical, canonical_map, sha256_hex};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// A row as column name to value: integers as decimal strings, columns that are null left out.
pub(crate) type Document = BTreeMap<String, String>;

/// What a row says in its column `details`.
pub(crate) type Details = Vec<(&'static str, Value)>;

pub(crate) fn details_text(details: Details, origin: Option<&str>) -> String {
    let mut text: Map<_, _> = details.into_iter().map(|(name, value)| (name.to_owned(), value)).collect();
    if let Some(origin) = origin {
        text.insert("origin".to_owned(), origin.into());
    }
    canonical(&Value::Object(text))
}

/// Action and details of a new retention. `shorter` says that it needs the right to weaken one.
pub(crate) fn retention(mode: &str, until: i64, shorter: bool) -> (&'static str, Details) {
    let action = if shorter { "bypass-retention" } else { "write" };
    (action, vec![("mode", mode.into()), ("until", until.to_string().into())])
}

pub(crate) fn legal_hold(on: bool) -> (&'static str, Details) {
    (if on { "write" } else { "bypass-retention" }, vec![("legalHold", on.into())])
}

/// Hash of a row, with or without its own `hash`.
pub(crate) fn row_hash(row: &Document) -> String {
    let mut row = row.clone();
    row.remove("hash");
    let previous = row.get("prev_hash").map(String::as_str).unwrap_or_default();
    sha256_hex(format!("{previous}\n{}", canonical_map(&row)))
}

/// Checks rows in their order.
#[derive(Default)]
pub(crate) struct Chain {
    /// Rows that are right.
    pub seq: i64,
    pub hash: String,
    /// The first position that is not what it was, or missing.
    pub bad: Option<i64>,
}

impl Chain {
    /// The value of `meta:audit` that belongs to the rows so far.
    pub(crate) fn head(&self) -> Option<String> {
        (self.seq > 0).then(|| format!("{}:{}", self.seq, self.hash))
    }

    pub(crate) fn add(&mut self, row: &Document) {
        let next = self.seq + 1;
        let is = |column: &str, wanted: &str| row.get(column).is_some_and(|value| value == wanted);
        if self.bad.is_some() {
            return;
        }
        let hash = row_hash(row);
        if is("seq", &next.to_string()) && is("prev_hash", &self.hash) && is("hash", &hash) {
            (self.seq, self.hash) = (next, hash);
        } else {
            self.bad = Some(next);
        }
    }

    /// Compares with the recorded end, which shows that the last rows are gone.
    pub(crate) fn end(&mut self, head: Option<&str>) {
        if self.bad.is_none() && head.filter(|head| !head.is_empty()) != self.head().as_deref() {
            self.bad = Some(self.seq + 1);
        }
    }
}
