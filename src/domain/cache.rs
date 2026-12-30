//! A bounded cache of content in the memory of one process.
//!
//! A generation never changes, so an entry never gets old. Which generation is current is asked
//! in the catalog every time, after the authorizer.

use super::state::text;
use bytes::Bytes;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Namespace, generation, transform, first byte and byte after the last.
pub(crate) type Name = (String, String, Option<String>, u64, u64);

/// What the cache holds and did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CacheStats {
    /// Objects and ranges in it.
    pub entries: u64,
    /// Their bytes.
    #[serde(serialize_with = "text")]
    pub bytes: u64,
    /// The bound.
    #[serde(serialize_with = "text")]
    pub max_bytes: u64,
    /// Reads that it answered.
    pub hits: u64,
    /// Reads that it could not answer.
    pub misses: u64,
}

#[derive(Default)]
struct Entries {
    /// Content and time of the last use.
    by_name: HashMap<Name, (Bytes, u64)>,
    by_use: BTreeMap<u64, Name>,
    uses: u64,
    stats: CacheStats,
}

impl Entries {
    fn remove(&mut self, name: &Name) {
        if let Some((content, at)) = self.by_name.remove(name) {
            self.by_use.remove(&at);
            self.stats.bytes -= content.len() as u64;
        }
    }

    fn insert(&mut self, name: Name, content: Bytes) {
        self.uses += 1;
        self.stats.bytes += content.len() as u64;
        self.by_use.insert(self.uses, name.clone());
        self.by_name.insert(name, (content, self.uses));
    }
}

/// Forgets what was not used for the longest time.
pub(crate) struct Cache {
    largest: u64,
    entries: Mutex<Entries>,
}

impl Cache {
    pub(crate) fn new(max_bytes: u64, largest: u64) -> Self {
        let stats = CacheStats { max_bytes, ..CacheStats::default() };
        Cache { largest: largest.min(max_bytes), entries: Mutex::new(Entries { stats, ..Entries::default() }) }
    }

    fn lock(&self) -> MutexGuard<'_, Entries> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn takes(&self, size: u64) -> bool {
        size <= self.largest
    }

    pub(crate) fn get(&self, name: &Name) -> Option<Bytes> {
        let mut entries = self.lock();
        let Some((content, _)) = entries.by_name.get(name).cloned() else {
            entries.stats.misses += 1;
            return None;
        };
        entries.remove(name);
        entries.insert(name.clone(), content.clone());
        entries.stats.hits += 1;
        Some(content)
    }

    /// Keeps content that is complete and verified.
    pub(crate) fn put(&self, name: Name, content: Bytes) {
        let mut entries = self.lock();
        entries.remove(&name);
        entries.insert(name, content);
        while entries.stats.bytes > entries.stats.max_bytes {
            let Some((_, oldest)) = entries.by_use.first_key_value() else { break };
            let oldest = oldest.clone();
            entries.remove(&oldest);
        }
    }

    pub(crate) fn clear(&self) {
        let mut entries = self.lock();
        let CacheStats { max_bytes, hits, misses, .. } = entries.stats;
        *entries =
            Entries { stats: CacheStats { max_bytes, hits, misses, ..CacheStats::default() }, ..Entries::default() };
    }

    pub(crate) fn stats(&self) -> CacheStats {
        let entries = self.lock();
        CacheStats { entries: entries.by_name.len() as u64, ..entries.stats }
    }
}
