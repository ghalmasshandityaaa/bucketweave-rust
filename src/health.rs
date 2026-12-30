//! What this process observed about its targets: breakers, throttling and samples.

use crate::domain::failure::Class;
use crate::domain::limits::names;
use crate::domain::planner::Sample;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

const FAILURES: u32 = 3;
const OPEN_MS: i64 = 30_000;
const SAMPLES: usize = 100;

names! {
    /// Kind of request a breaker watches.
    Traffic {
        /// GET and HEAD.
        Read = "read",
        /// PUT and copy.
        Write = "write",
        /// DELETE.
        Delete = "delete",
    }
}

#[derive(Default)]
struct Breaker {
    failures: u32,
    /// Closed when 0. After this time one probe may go through.
    open_until: i64,
}

#[derive(Default)]
struct Observed {
    breakers: [Breaker; 3],
    throttled_until: i64,
    /// Time, duration and success, oldest first.
    samples: VecDeque<(i64, i64, bool)>,
}

/// Change of a breaker, for events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Change {
    Opened,
    Closed,
}

/// State of one provider as this process sees it.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ProviderHealth {
    /// Provider id.
    pub id: String,
    /// Mode in the configuration.
    pub mode: &'static str,
    /// `read`, `write` and `delete` to `closed`, `open` or `half-open`.
    pub breakers: BTreeMap<&'static str, &'static str>,
    /// The provider asked to wait until then, ms since the epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throttled_until: Option<i64>,
    /// Writes are suspended until then because the allowance is used up.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suspended_until: Option<i64>,
    /// Median duration of recent requests in ms.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_ms: Option<i64>,
    /// Failures per million recent requests.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fail_ppm: Option<i64>,
    /// Result of a probe: `ok` or a failure class. Only when a probe was asked for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe: Option<&'static str>,
}

/// By target fingerprint.
#[derive(Default)]
pub(crate) struct Health(Mutex<HashMap<String, Observed>>);

/// A request that is under way. Dropped before `finish` it says nothing about the target: the
/// caller ended it, or gave a body that cannot be stored.
pub(crate) struct Asked<'a> {
    health: &'a Health,
    fp: &'a str,
    traffic: Traffic,
    started: i64,
    /// The end of the pause before and since this probe of an open breaker.
    probe: Option<(i64, i64)>,
}

impl Asked<'_> {
    pub(crate) fn finish(mut self, failed: Option<Class>, now: i64) -> Option<Change> {
        self.probe = None;
        self.health.finish(self.fp, self.traffic, failed, self.started, now)
    }
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if let Some((before, since)) = self.probe
            && let Some(seen) = self.health.lock().get_mut(self.fp)
        {
            let open_until = &mut seen.breakers[self.traffic as usize].open_until;
            if *open_until == since {
                *open_until = before;
            }
        }
    }
}

impl Health {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Observed>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn is_open(&self, fp: &str, traffic: Traffic, now: i64) -> bool {
        self.lock().get(fp).is_some_and(|seen| seen.breakers[traffic as usize].open_until > now)
    }

    /// Called before a request. The probe of an open breaker keeps others out for another
    /// period, or until it ends without a result.
    pub(crate) fn start<'a>(&'a self, fp: &'a str, traffic: Traffic, now: i64) -> Asked<'a> {
        let mut asked = Asked { health: self, fp, traffic, started: now, probe: None };
        if let Some(seen) = self.lock().get_mut(fp) {
            let open_until = &mut seen.breakers[traffic as usize].open_until;
            if *open_until > 0 {
                asked.probe = Some((*open_until, now + OPEN_MS));
                *open_until = now + OPEN_MS;
            }
        }
        asked
    }

    fn finish(&self, fp: &str, traffic: Traffic, failed: Option<Class>, started: i64, now: i64) -> Option<Change> {
        let mut all = self.lock();
        let seen = all.entry(fp.to_owned()).or_default();
        if seen.samples.len() == SAMPLES {
            seen.samples.pop_front();
        }
        let unavailable = matches!(failed, Some(Class::Connect | Class::Transient));
        seen.samples.push_back((now, (now - started).max(0), !unavailable));
        let breaker = &mut seen.breakers[traffic as usize];
        let was_open = breaker.open_until > 0;
        if !unavailable {
            *breaker = Breaker::default();
            return was_open.then_some(Change::Closed);
        }
        breaker.failures += 1;
        if breaker.failures < FAILURES {
            return None;
        }
        breaker.open_until = now + OPEN_MS;
        (!was_open).then_some(Change::Opened)
    }

    pub(crate) fn throttle(&self, fp: &str, until: i64) {
        let mut all = self.lock();
        let seen = all.entry(fp.to_owned()).or_default();
        seen.throttled_until = seen.throttled_until.max(until);
    }

    pub(crate) fn throttled_until(&self, fp: &str) -> i64 {
        self.lock().get(fp).map_or(0, |seen| seen.throttled_until)
    }

    pub(crate) fn sample(&self, fp: &str, now: i64) -> Option<Sample> {
        let all = self.lock();
        let samples = &all.get(fp)?.samples;
        let count = samples.len();
        let mut times: Vec<i64> = samples.iter().map(|(_, time, _)| *time).collect();
        times.sort_unstable();
        let failed = samples.iter().filter(|(_, _, good)| !good).count() as i64;
        Some(Sample {
            p50_ms: *times.get(count.checked_sub(1)? / 2)?,
            fail_ppm: failed * 1_000_000 / count as i64,
            count: count as i64,
            age_ms: samples.get(count.saturating_sub(10)).map_or(0, |(at, _, _)| now - at),
        })
    }

    pub(crate) fn report(&self, fp: &str, now: i64) -> BTreeMap<&'static str, &'static str> {
        let all = self.lock();
        Traffic::ALL
            .iter()
            .map(|traffic| {
                let until = all.get(fp).map_or(0, |seen| seen.breakers[*traffic as usize].open_until);
                let state = match until {
                    0 => "closed",
                    until if until > now => "open",
                    _ => "half-open",
                };
                (traffic.as_str(), state)
            })
            .collect()
    }
}
