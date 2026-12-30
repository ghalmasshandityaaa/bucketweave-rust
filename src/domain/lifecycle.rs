//! Which objects and old versions a rule removes. No clock and no database (EXTENSIONS section 6).

use super::json::map_value;
use super::names::{is_identifier, is_key};
use crate::error::{Error, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// Old versions: those that are not the object any more. Every given condition has to hold.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Noncurrent {
    /// This many of the newest stay.
    pub keep_last: Option<u32>,
    /// Since they were replaced or deleted.
    pub older_than: Option<Duration>,
}

/// Deletes the objects for which every given condition holds; with `noncurrent`, old versions
/// instead.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LifecycleRule {
    /// Name of the rule: lower case letters, digits, `_` and `-`.
    pub id: String,
    /// Beginning of the key. `Some("")` is every key.
    pub prefix: Option<String>,
    /// Tags the object has.
    pub tags: BTreeMap<String, String>,
    /// Since the last write or move of the object.
    pub older_than: Option<Duration>,
    /// Inclusive.
    pub min_size: Option<u64>,
    /// Inclusive.
    pub max_size: Option<u64>,
    /// Old versions instead of objects.
    pub noncurrent: Option<Noncurrent>,
}

fn ms(time: Duration) -> i64 {
    i64::try_from(time.as_millis()).unwrap_or(i64::MAX)
}

/// What a rule looks at.
pub(crate) struct Item<'a> {
    pub key: &'a str,
    pub size: i64,
    pub tags: &'a BTreeMap<String, String>,
    /// Beginning of its age.
    pub since: i64,
}

impl LifecycleRule {
    /// The stored form.
    pub(crate) fn document(&self) -> Value {
        let mut matches = json!({});
        let texts = [
            ("prefix", self.prefix.clone()),
            ("olderThanMs", self.older_than.map(|time| ms(time).to_string())),
            ("minSize", self.min_size.map(|size| size.to_string())),
            ("maxSize", self.max_size.map(|size| size.to_string())),
        ];
        for (name, text) in texts {
            if let Some(text) = text {
                matches[name] = text.into();
            }
        }
        if !self.tags.is_empty() {
            matches["tags"] = map_value(&self.tags);
        }
        let mut out = json!({ "id": self.id, "match": matches });
        if let Some(old) = &self.noncurrent {
            out["noncurrent"] = json!({});
            if let Some(count) = old.keep_last {
                out["noncurrent"]["keepLast"] = count.to_string().into();
            }
            if let Some(time) = old.older_than {
                out["noncurrent"]["olderThanMs"] = ms(time).to_string().into();
            }
        }
        out
    }

    /// `None` for something that another version wrote.
    pub(crate) fn parse(document: &Value) -> Option<Self> {
        fn number<T: std::str::FromStr>(from: &Value, name: &str) -> Option<Option<T>> {
            match from.get(name) {
                None => Some(None),
                Some(text) => Some(Some(text.as_str()?.parse().ok()?)),
            }
        }
        let time = |from, name| Some(number::<u64>(from, name)?.map(Duration::from_millis));
        let known = |from: &Value, names: &[&str]| Some(from.as_object()?.keys().all(|key| names.contains(&&**key)));
        let matches = document.get("match")?;
        let old = document.get("noncurrent");
        let all_known = known(document, &["id", "match", "noncurrent"])?
            && known(matches, &["prefix", "tags", "olderThanMs", "minSize", "maxSize"])?
            && old.is_none_or(|old| known(old, &["keepLast", "olderThanMs"]) == Some(true));
        if !all_known {
            // A condition that is not understood must not be left out.
            return None;
        }
        Some(LifecycleRule {
            id: document.get("id")?.as_str()?.to_owned(),
            prefix: match matches.get("prefix") {
                None => None,
                Some(prefix) => Some(prefix.as_str()?.to_owned()),
            },
            tags: match matches.get("tags") {
                None => BTreeMap::new(),
                Some(tags) => serde_json::from_value(tags.clone()).ok()?,
            },
            older_than: time(matches, "olderThanMs")?,
            min_size: number(matches, "minSize")?,
            max_size: number(matches, "maxSize")?,
            noncurrent: match old {
                None => None,
                Some(old) => {
                    Some(Noncurrent { keep_last: number(old, "keepLast")?, older_than: time(old, "olderThanMs")? })
                }
            },
        })
    }

    pub(crate) fn matches(&self, item: &Item<'_>, now: i64) -> bool {
        let size = item.size as u64;
        item.key.starts_with(self.prefix.as_deref().unwrap_or_default())
            && self.tags.iter().all(|(name, value)| item.tags.get(name) == Some(value))
            && self.older_than.is_none_or(|time| now - item.since > ms(time))
            && self.min_size.is_none_or(|least| size >= least)
            && self.max_size.is_none_or(|most| size <= most)
    }
}

impl Noncurrent {
    /// `place` 0 is the newest version that is not current.
    pub(crate) fn matches(&self, place: usize, since: i64, now: i64) -> bool {
        self.keep_last.is_none_or(|count| place >= count as usize)
            && self.older_than.is_none_or(|time| now - since > ms(time))
    }
}

pub(crate) fn check(rules: &[LifecycleRule]) -> Result<()> {
    let ids: BTreeSet<&str> = rules.iter().map(|rule| rule.id.as_str()).collect();
    if rules.is_empty() || ids.len() != rules.len() {
        return Err(Error::argument("rules"));
    }
    for (index, rule) in rules.iter().enumerate() {
        let fail = |field: &str| Err(Error::argument(&format!("rules[{index}]{field}")));
        if !is_identifier(&rule.id) {
            return fail(".id");
        }
        if rule.prefix.as_deref().is_some_and(|prefix| !prefix.is_empty() && !is_key(prefix)) {
            return fail(".prefix");
        }
        match &rule.noncurrent {
            Some(old) if *old == Noncurrent::default() => return fail(".noncurrent"),
            // An empty rule is a mistake sooner than the wish to delete everything; an empty prefix
            // says that.
            None if *rule == (LifecycleRule { id: rule.id.clone(), ..LifecycleRule::default() }) => return fail(""),
            _ => {}
        }
    }
    Ok(())
}

/// What every key begins with that any of the rules can match.
pub(crate) fn common_prefix(rules: &[LifecycleRule]) -> String {
    let mut prefixes = rules.iter().map(|rule| rule.prefix.as_deref().unwrap_or_default());
    let first = prefixes.next().unwrap_or_default();
    prefixes
        .fold(first, |common, prefix| {
            let same = common.char_indices().zip(prefix.chars()).find(|((_, a), b)| a != b);
            let end = same.map_or(common.len().min(prefix.len()), |((at, _), _)| at);
            &common[..end]
        })
        .to_owned()
}
