//! Rolling counts of provider requests: one slot per minute, and fixed buckets for the durations.

use super::limits::Op;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

const SLOT_MS: i64 = 60_000;
const SLOTS: usize = 60;
/// Upper ends in ms, inclusive. What takes longer is in one more bucket.
const BOUNDS_MS: [i64; 13] = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000];

type Buckets = [u64; BOUNDS_MS.len() + 1];

#[derive(Clone, Default)]
struct Series {
    buckets: Buckets,
    outcomes: BTreeMap<&'static str, u64>,
}

impl Series {
    fn add(&mut self, other: &Series) {
        for (sum, more) in self.buckets.iter_mut().zip(other.buckets) {
            *sum += more;
        }
        for (outcome, count) in &other.outcomes {
            *self.outcomes.entry(outcome).or_default() += count;
        }
    }

    /// The upper end of the bucket that holds it, or `None` when it lies beyond the last end.
    fn quantile(&self, percent: u64) -> Option<i64> {
        let count: u64 = self.buckets.iter().sum();
        let wanted = (count * percent).div_ceil(100);
        let mut seen = 0;
        BOUNDS_MS.iter().zip(self.buckets).find_map(|(bound, found)| {
            seen += found;
            (seen >= wanted).then_some(*bound)
        })
    }
}

#[derive(Default)]
struct Slot {
    /// Minutes since the epoch.
    number: i64,
    series: BTreeMap<(String, Op), Series>,
}

/// Counts and durations of one kind of request to one provider.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RequestMetrics {
    /// Provider id.
    pub provider_id: String,
    /// For example `put`.
    pub operation: &'static str,
    /// Requests.
    pub count: u64,
    /// Those without a good answer.
    pub failed: u64,
    /// `ok` or a failure class to their number.
    pub outcomes: BTreeMap<&'static str, u64>,
    /// Half of the requests took at most this long. `None`: longer than the last bound.
    pub p50_ms: Option<i64>,
    /// The same for 95 percent.
    pub p95_ms: Option<i64>,
    /// The same for 99 percent.
    pub p99_ms: Option<i64>,
    /// Upper ends of the buckets, inclusive.
    pub bounds_ms: &'static [i64],
    /// Requests per bucket; the last one is for what took longer than every bound.
    pub buckets: Vec<u64>,
}

/// Memory stays the same however many requests there are.
pub(crate) struct Meter(Mutex<Vec<Slot>>);

impl Default for Meter {
    fn default() -> Self {
        Meter(Mutex::new((0..SLOTS).map(|_| Slot::default()).collect()))
    }
}

impl Meter {
    pub(crate) const LONGEST_MS: i64 = SLOT_MS * SLOTS as i64;

    pub(crate) fn record(&self, provider: &str, op: Op, outcome: &'static str, took: i64, now: i64) {
        let number = now.div_euclid(SLOT_MS);
        let mut slots = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = &mut slots[number.rem_euclid(SLOTS as i64) as usize];
        if slot.number != number {
            *slot = Slot { number, ..Slot::default() };
        }
        let series = slot.series.entry((provider.to_owned(), op)).or_default();
        series.buckets[BOUNDS_MS.partition_point(|bound| *bound < took)] += 1;
        *series.outcomes.entry(outcome).or_default() += 1;
    }

    /// The requests of the last `window` ms, in whole minutes.
    pub(crate) fn snapshot(&self, now: i64, window: i64) -> Vec<RequestMetrics> {
        let last = now.div_euclid(SLOT_MS);
        let first = (now - window).div_euclid(SLOT_MS).max(last - SLOTS as i64 + 1);
        let mut sums: BTreeMap<(String, Op), Series> = BTreeMap::new();
        for slot in self.0.lock().unwrap_or_else(PoisonError::into_inner).iter() {
            if (first..=last).contains(&slot.number) {
                for (name, series) in &slot.series {
                    sums.entry(name.clone()).or_default().add(series);
                }
            }
        }
        sums.into_iter()
            .map(|((provider_id, op), series)| {
                let count = series.buckets.iter().sum();
                RequestMetrics {
                    provider_id,
                    operation: op.as_str(),
                    count,
                    failed: count - series.outcomes.get("ok").copied().unwrap_or(0),
                    p50_ms: series.quantile(50),
                    p95_ms: series.quantile(95),
                    p99_ms: series.quantile(99),
                    bounds_ms: &BOUNDS_MS,
                    buckets: series.buckets.to_vec(),
                    outcomes: series.outcomes,
                }
            })
            .collect()
    }
}
