//! Threshold, incident and recovery messages to Slack, Discord, Telegram, e-mail and a signed
//! webhook.
//!
//! ```ignore
//! let notifier = Arc::new(Notifier::new(Incidents::default(), vec![Box::new(Slack { url })]));
//! let config = config.on_event({ let notifier = notifier.clone(); move |event| notifier.on_event(event) });
//! // From a scheduled job:
//! notifier.check_usage(&client.usage().await?);
//! notifier.flush().await;
//! ```
//!
//! Your application replaces the channels. `on_event` only queues, so it never blocks an operation;
//! nothing is sent until `flush`. The queue and what was announced are in memory: a restart forgets
//! them, and every process has its own breakers.

mod channels;
mod incidents;

pub use channels::{Channel, Discord, Email, Slack, Telegram, Webhook};
pub use incidents::{Incidents, Kind, Message};

use bucketweave::{Event, UsageReport};
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Messages times channels. When it is full the oldest goes.
const MAX_PENDING: usize = 100;
const MAX_ATTEMPTS: u32 = 5;

struct Pending {
    channel: usize,
    message: Message,
    attempts: u32,
}

struct State {
    incidents: Incidents,
    queue: VecDeque<Pending>,
}

/// Queues messages for its channels.
pub struct Notifier {
    channels: Vec<Box<dyn Channel>>,
    state: Mutex<State>,
    flushing: tokio::sync::Mutex<()>,
}

impl State {
    fn trim(&mut self) {
        let extra = self.queue.len().saturating_sub(MAX_PENDING);
        self.queue.drain(..extra);
    }
}

impl Notifier {
    pub fn new(incidents: Incidents, channels: Vec<Box<dyn Channel>>) -> Self {
        let state = Mutex::new(State { incidents, queue: VecDeque::new() });
        Notifier { channels, state, flushing: tokio::sync::Mutex::new(()) }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, state: &mut State, messages: Vec<Message>) {
        for message in messages {
            for channel in 0..self.channels.len() {
                state.queue.push_back(Pending { channel, message: message.clone(), attempts: 0 });
            }
        }
        state.trim();
    }

    /// For `Config::on_event`.
    pub fn on_event(&self, event: &Event) {
        let mut state = self.state();
        let messages = state.incidents.observe(event);
        self.add(&mut state, messages);
    }

    /// Compares a usage report with the levels.
    pub fn check_usage(&self, report: &UsageReport) {
        let mut state = self.state();
        let messages = state.incidents.usage(report);
        self.add(&mut state, messages);
    }

    /// How many deliveries wait.
    pub fn pending(&self) -> usize {
        self.state().queue.len()
    }

    /// Sends what is queued. After a failure a channel gets nothing more until the next call, to keep
    /// the order.
    pub async fn flush(&self) {
        let Ok(_one) = self.flushing.try_lock() else { return };
        let (batch, now) = {
            let mut state = self.state();
            let messages = state.incidents.waiting();
            self.add(&mut state, messages);
            (std::mem::take(&mut state.queue), state.incidents.now())
        };
        let mut failed = BTreeSet::new();
        let mut keep = VecDeque::new();
        for mut pending in batch {
            if failed.contains(&pending.channel) {
                keep.push_back(pending);
                continue;
            }
            let Err(reason) = self.channels[pending.channel].send(&pending.message, now).await else { continue };
            failed.insert(pending.channel);
            pending.attempts += 1;
            let given_up = pending.attempts >= MAX_ATTEMPTS;
            eprintln!("notification {}: {reason}{}", pending.message.key, if given_up { ", given up" } else { "" });
            if !given_up {
                keep.push_back(pending);
            }
        }
        let mut state = self.state();
        keep.append(&mut state.queue);
        state.queue = keep;
        state.trim();
    }
}
