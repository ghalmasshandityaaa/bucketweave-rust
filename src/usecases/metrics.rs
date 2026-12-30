//! Counts and durations of provider requests in this process. No decision is made from them.

use crate::domain::meter::{Meter, RequestMetrics};
use crate::engine::Engine;
use crate::error::{Error, Result};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

/// Nothing is recorded before [`Metrics::start`]. Memory stays the same however many requests there
/// are.
pub struct Metrics<'a> {
    pub(crate) engine: &'a Arc<Engine>,
}

impl Metrics<'_> {
    /// Begins to count. Does nothing when it has begun.
    pub fn start(&self) {
        self.engine.meter.write().unwrap_or_else(PoisonError::into_inner).get_or_insert_with(Meter::default);
    }

    /// Stops, and forgets what was counted.
    pub fn stop(&self) {
        *self.engine.meter.write().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// The requests of the last `window`, up to an hour, per provider and operation, in whole
    /// minutes.
    pub fn snapshot(&self, window: Duration) -> Result<Vec<RequestMetrics>> {
        let window = i64::try_from(window.as_millis()).unwrap_or(i64::MAX);
        if !(1..=Meter::LONGEST_MS).contains(&window) {
            return Err(Error::argument("window"));
        }
        let meter = self.engine.meter.read().unwrap_or_else(PoisonError::into_inner);
        Ok(meter.as_ref().map(|meter| meter.snapshot(self.engine.now(), window)).unwrap_or_default())
    }
}
