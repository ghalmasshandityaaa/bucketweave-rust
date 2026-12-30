use crate::{Clock, system_clock};
use bucketweave::{Event, UsageReport};
use std::collections::BTreeMap;
use std::time::Duration;

/// What a message is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Threshold,
    Incident,
    Recovery,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Threshold => "threshold",
            Kind::Incident => "incident",
            Kind::Recovery => "recovery",
        }
    }
}

/// Plain text. Every channel escapes it for itself.
#[derive(Clone, Debug)]
pub struct Message {
    pub kind: Kind,
    pub key: String,
    pub title: String,
    pub text: String,
    /// Milliseconds since the epoch.
    pub at: i64,
}

struct Known {
    kind: Kind,
    title: &'static str,
    text: String,
    open: bool,
    due: bool,
    /// The channels heard of it and not yet of its end.
    told: bool,
    level: u32,
    sent_level: u32,
    sent_at: Option<i64>,
}

/// Decides what to say and when, without any input or output.
///
/// An incident has a key. It is announced once, again only after the cooldown and while it is still
/// being seen (a higher usage level at once), and its recovery is told only if it was announced.
/// During maintenance nothing is said; what is still open afterwards is said then. Events of one kind
/// (type, provider, code) share a key, so a burst is one message.
pub struct Incidents {
    pub cooldown: Duration,
    /// Percent of a limit.
    pub levels: Vec<u32>,
    /// Whether nothing is to be said at this time, ms.
    pub maintenance: Box<dyn Fn(i64) -> bool + Send>,
    pub clock: Clock,
    known: BTreeMap<String, Known>,
}

impl Default for Incidents {
    fn default() -> Self {
        Incidents {
            cooldown: Duration::from_secs(3600),
            levels: vec![80, 95, 100],
            maintenance: Box::new(|_| false),
            clock: system_clock(),
            known: BTreeMap::new(),
        }
    }
}

fn plain(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).take(100).collect()
}

impl Incidents {
    pub(super) fn now(&self) -> i64 {
        (self.clock)()
    }

    pub(super) fn observe(&mut self, event: &Event) -> Vec<Message> {
        let provider = plain(event.provider_id.as_deref().unwrap_or_default());
        let operation = plain(event.operation_id.as_deref().unwrap_or_default());
        let (code, outcome) = (event.code.unwrap_or_default(), event.outcome);
        let place = plain(&event.namespace);
        let mut opened = |key: String, kind, title, text: String| {
            self.opened(key, kind, title, format!("{place}: {text}"), 0).into_iter().collect()
        };
        match event.kind {
            "quota.warning" => opened(
                format!("quota.warning/{provider}/{outcome}"),
                Kind::Threshold,
                "Quota warning",
                format!("provider {provider} passed the warning level of {outcome}."),
            ),
            "quota.exhausted" => opened(
                format!("quota.exhausted/{provider}"),
                Kind::Incident,
                "Quota exhausted",
                format!("provider {provider} has no room left."),
            ),
            "provider.opened" => opened(
                format!("provider/{provider}/{outcome}"),
                Kind::Incident,
                "Provider failing",
                format!("provider {provider} fails {outcome} requests and is skipped."),
            ),
            "provider.closed" => {
                let text = format!("{place}: provider {provider} answers {outcome} requests again.");
                self.closed(&format!("provider/{provider}/{outcome}"), "Provider recovered", text).into_iter().collect()
            }
            "job.failed" => opened(
                format!("job.failed/{code}"),
                Kind::Incident,
                "Job failed",
                format!("a job failed with {code}, operation {operation}."),
            ),
            "transfer.uncertain" => opened(
                "transfer.uncertain".to_owned(),
                Kind::Incident,
                "Outcome unknown",
                format!("the outcome of operation {operation} is unknown."),
            ),
            "content.quarantined" => opened(
                format!("content.quarantined/{code}"),
                Kind::Incident,
                "Content quarantined",
                format!("content was rejected with {code}, operation {operation}."),
            ),
            "copy.quarantined" => opened(
                format!("copy.quarantined/{provider}"),
                Kind::Incident,
                "Copy quarantined",
                format!("a copy on provider {provider} was set aside."),
            ),
            _ => Vec::new(),
        }
    }

    /// Compares a report with the levels. Rows without a limit say nothing.
    pub(super) fn usage(&mut self, report: &UsageReport) -> Vec<Message> {
        let mut out = Vec::new();
        for row in &report.groups {
            let used = row.committed + row.reserved + row.external;
            out.extend(self.used(&row.billing_group, row.metric, &row.window, used, row.max));
        }
        out
    }

    /// One counter with its limit.
    pub fn used(&mut self, group: &str, metric: &str, window: &str, used: i64, max: Option<i64>) -> Option<Message> {
        let max = max.filter(|max| *max > 0)?;
        let percent = u32::try_from(i128::from(used.max(0)) * 100 / i128::from(max)).unwrap_or(u32::MAX);
        let level = self.levels.iter().copied().filter(|level| percent >= *level).max().unwrap_or(0);
        let group = plain(group);
        let key = format!("usage/{group}/{metric}/{window}");
        let text = format!("{metric} (window {window}) of billing group {group} is at {percent}% of its limit.");
        match level {
            0 => self.closed(&key, "Usage back to normal", text),
            _ => self.opened(key, Kind::Threshold, "Usage threshold", text, level),
        }
    }

    /// What waited for the end of a maintenance window or of a cooldown.
    pub(super) fn waiting(&mut self) -> Vec<Message> {
        let keys: Vec<_> = self.known.keys().cloned().collect();
        keys.iter().filter_map(|key| self.say(key)).collect()
    }

    fn opened(&mut self, key: String, kind: Kind, title: &'static str, text: String, level: u32) -> Option<Message> {
        let known = self.known.entry(key.clone()).or_insert(Known {
            kind,
            title,
            text: String::new(),
            open: true,
            due: true,
            told: false,
            level,
            sent_level: 0,
            sent_at: None,
        });
        (known.kind, known.title, known.text, known.level) = (kind, title, text, level);
        (known.open, known.due) = (true, true);
        self.say(&key)
    }

    fn closed(&mut self, key: &str, title: &'static str, text: String) -> Option<Message> {
        let known = self.known.get_mut(key).filter(|known| known.open)?;
        (known.title, known.text, known.open, known.due) = (title, text, false, false);
        self.say(key)
    }

    fn say(&mut self, key: &str) -> Option<Message> {
        let now = self.now();
        if (self.maintenance)(now) {
            return None;
        }
        let cooldown = self.cooldown.as_millis() as i64;
        let known = self.known.get_mut(key)?;
        let kind = if known.open {
            let cooling = known.sent_at.is_some_and(|at| now - at < cooldown);
            if !known.due || cooling && !(known.told && known.level > known.sent_level) {
                return None;
            }
            (known.due, known.told, known.sent_at, known.sent_level) = (false, true, Some(now), known.level);
            known.kind
        } else {
            if !std::mem::take(&mut known.told) {
                return None;
            }
            Kind::Recovery
        };
        Some(Message { kind, key: key.to_owned(), title: known.title.to_owned(), text: known.text.clone(), at: now })
    }
}
