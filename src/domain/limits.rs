//! Metrics, windows and the charges of an operation (SPEC section 4).

use super::json::canonical;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub(crate) const DAY_MS: i64 = 86_400_000;

macro_rules! names {
    ($(#[$meta:meta])* $name:ident { $($(#[$doc:meta])* $variant:ident = $text:literal),* $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name { $($(#[$doc])* $variant),* }

        impl $name {
            #[allow(dead_code)]
            pub(crate) const ALL: &[$name] = &[$($name::$variant),*];

            /// The name used in the contract.
            pub fn as_str(self) -> &'static str {
                match self { $($name::$variant => $text),* }
            }

            #[allow(dead_code)]
            pub(crate) fn parse(text: &str) -> Option<$name> {
                match text { $($text => Some($name::$variant),)* _ => None }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}
pub(crate) use names;

names! {
    /// What a limit counts. The variants are in the order of their names, as charges are sorted.
    Metric {
        /// Stored bytes.
        Bytes = "bytes",
        /// Requests of class A.
        ClassA = "class_a",
        /// Requests of class B.
        ClassB = "class_b",
        /// Requests of class C.
        ClassC = "class_c",
        /// Requests of class D.
        ClassD = "class_d",
        /// Bytes read from the provider.
        Egress = "egress",
        /// Bytes sent to the provider.
        Ingress = "ingress",
        /// Stored objects.
        Objects = "objects",
        /// Requests of any kind.
        Requests = "requests",
    }
}

names! {
    /// A request an adapter can send.
    Op {
        /// PutObject.
        Put = "put",
        /// GetObject.
        Get = "get",
        /// HeadObject.
        Head = "head",
        /// DeleteObject.
        Delete = "delete",
        /// CopyObject.
        Copy = "copy",
        /// List objects or versions.
        List = "list",
        /// CreateMultipartUpload.
        MultipartBegin = "multipart_begin",
        /// UploadPart.
        MultipartPart = "multipart_part",
        /// CompleteMultipartUpload.
        MultipartComplete = "multipart_complete",
        /// AbortMultipartUpload.
        MultipartAbort = "multipart_abort",
    }
}

/// Period after which a limit starts again. All windows are in UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Window {
    /// Never starts again.
    None,
    /// Calendar month.
    Month,
    /// Calendar day.
    Day,
    /// Month that begins on this day, 1 to 28.
    Cycle(u8),
    /// The last days including today, 1 to 90.
    Rolling(u8),
}

impl fmt::Display for Window {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Window::None => f.write_str("none"),
            Window::Month => f.write_str("month"),
            Window::Day => f.write_str("day"),
            Window::Cycle(day) => write!(f, "cycle:{day}"),
            Window::Rolling(days) => write!(f, "rolling:{days}"),
        }
    }
}

impl Window {
    pub(crate) fn parse(text: &str) -> Option<Window> {
        let window = match text {
            "none" => Window::None,
            "month" => Window::Month,
            "day" => Window::Day,
            _ => {
                let (kind, count) = text.split_once(':')?;
                let count = count.parse().ok()?;
                match kind {
                    "cycle" => Window::Cycle(count),
                    "rolling" => Window::Rolling(count),
                    _ => return None,
                }
            }
        };
        (window.is_valid() && window.to_string() == text).then_some(window)
    }

    pub(crate) fn is_valid(self) -> bool {
        match self {
            Window::Cycle(day) => (1..=28).contains(&day),
            Window::Rolling(days) => (1..=90).contains(&days),
            _ => true,
        }
    }

    /// The row a charge at `now` goes to.
    pub(crate) fn stored_id(self, now: i64) -> String {
        let (year, month, day) = civil(now.div_euclid(DAY_MS));
        match self {
            Window::None => String::new(),
            Window::Month => format!("m:{year:04}-{month:02}"),
            Window::Day | Window::Rolling(_) => format!("d:{year:04}-{month:02}-{day:02}"),
            Window::Cycle(start) => {
                let (year, month) = cycle_month(year, month, day, start);
                format!("c:{year:04}-{month:02}-{start:02}")
            }
        }
    }

    /// The rows that are added up for the use at `now`.
    pub(crate) fn sum_ids(self, now: i64) -> Vec<String> {
        match self {
            Window::Rolling(days) => {
                (0..i64::from(days)).rev().map(|back| Window::Day.stored_id(now - back * DAY_MS)).collect()
            }
            _ => vec![self.stored_id(now)],
        }
    }

    /// End of the window that contains `now`.
    pub(crate) fn ends_at(self, now: i64) -> Option<i64> {
        let today = now.div_euclid(DAY_MS);
        let (year, month, day) = civil(today);
        let days = match self {
            Window::None => return None,
            Window::Day | Window::Rolling(_) => today + 1,
            Window::Month => {
                let (year, month) = next_month(year, month);
                days_from_civil(year, month, 1)
            }
            Window::Cycle(start) => {
                let (year, month) = cycle_month(year, month, day, start);
                let (year, month) = next_month(year, month);
                days_from_civil(year, month, start)
            }
        };
        Some(days * DAY_MS)
    }
}

/// Year, month, day, hour, minute and second in UTC.
#[cfg_attr(not(any(feature = "azblob", feature = "gcs")), allow(dead_code))]
pub(crate) fn utc(ms: i64) -> (i64, u8, u8, i64, i64, i64) {
    let (year, month, day) = civil(ms.div_euclid(DAY_MS));
    let seconds = ms.rem_euclid(DAY_MS) / 1000;
    (year, month, day, seconds / 3600, seconds / 60 % 60, seconds % 60)
}

/// Year and month in which the running cycle began.
fn cycle_month(year: i64, month: u8, day: u8, start: u8) -> (i64, u8) {
    match (day >= start, month) {
        (true, _) => (year, month),
        (false, 1) => (year - 1, 12),
        (false, _) => (year, month - 1),
    }
}

fn next_month(year: i64, month: u8) -> (i64, u8) {
    if month == 12 { (year + 1, 1) } else { (year, month + 1) }
}

/// Days since the epoch to year, month and day (Howard Hinnant's algorithm).
fn civil(days: i64) -> (i64, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u8;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u8;
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

fn days_from_civil(year: i64, month: u8, day: u8) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let mp = (i64::from(month) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The most a billing group may use of a metric in a window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limit {
    pub(crate) metric: Metric,
    pub(crate) window: Window,
    pub(crate) max: i64,
    pub(crate) warn_percent: Option<u8>,
}

impl Limit {
    /// At most `max` of `metric` in each `window`.
    pub fn new(metric: Metric, window: Window, max: u64) -> Self {
        Limit { metric, window, max: i64::try_from(max).unwrap_or(-1), warn_percent: None }
    }

    /// Emit `quota.warning` when this share of the limit is used.
    #[must_use]
    pub fn warn_percent(mut self, percent: u8) -> Self {
        self.warn_percent = Some(percent);
        self
    }
}

/// Limits in the form and order of the policy document.
pub(crate) fn limits_value(limits: &[Limit]) -> Value {
    let mut rows: Vec<_> =
        limits.iter().map(|limit| (limit.metric.as_str(), limit.window.to_string(), limit)).collect();
    rows.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    rows.into_iter()
        .map(|(metric, window, limit)| {
            let mut row = json!({
                "metric": metric, "window": window, "max": limit.max.to_string(),
            });
            if let Some(percent) = limit.warn_percent {
                row["warnPercent"] = percent.to_string().into();
            }
            row
        })
        .collect()
}

/// Largest size of an object or a position in one: 1 PiB, far above every provider.
pub(crate) const MOST_BYTES: u64 = 1 << 50;

/// Largest amount that counts anywhere, so that no sum leaves 64 bits.
pub(crate) const MOST_COUNTED: i64 = 1 << 62;

/// How bytes get to a target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Stream,
    Direct,
    Multipart,
    NativeCopy,
    StreamedCopy,
    /// The side that is read in a streamed copy. Its requests are counted when they are sent, so only
    /// the fixtures of the contract plan it.
    #[cfg(test)]
    CopySource,
}

pub(crate) type OpCounts = BTreeMap<Op, i64>;

impl Mode {
    pub(crate) fn operations(self, size: i64, part_size: Option<i64>) -> OpCounts {
        match self {
            Mode::Stream | Mode::StreamedCopy => [(Op::Put, 2), (Op::Head, 1)].into(),
            Mode::Direct => [(Op::Put, 1), (Op::Head, 2), (Op::Copy, 1)].into(),
            Mode::NativeCopy => [(Op::Copy, 1), (Op::Head, 1)].into(),
            #[cfg(test)]
            Mode::CopySource => [(Op::Get, 1)].into(),
            Mode::Multipart => {
                let part = part_size.unwrap_or(i64::MAX).max(1);
                let parts = (size / part + i64::from(size % part > 0)).max(1);
                [(Op::MultipartBegin, 1), (Op::MultipartPart, parts), (Op::MultipartComplete, 1), (Op::Head, 1)].into()
            }
        }
    }

    /// Amount of every metric one target needs, before looking at its limits.
    pub(crate) fn needs(
        self,
        operations: &BTreeMap<Op, Metric>,
        size: i64,
        part_size: Option<i64>,
    ) -> BTreeMap<Metric, i64> {
        let mut needs = op_metrics(operations, &self.operations(size, part_size));
        let copies = match self {
            #[cfg(test)]
            Mode::CopySource => 0,
            Mode::Direct => 2,
            _ => 1,
        };
        needs.insert(Metric::Bytes, size.saturating_mul(copies));
        needs.insert(Metric::Objects, copies);
        match self {
            #[cfg(test)]
            Mode::CopySource => needs.insert(Metric::Egress, size),
            Mode::NativeCopy => None,
            _ => needs.insert(Metric::Ingress, size),
        };
        needs
    }
}

/// Requests to the metrics they count for.
pub(crate) fn op_metrics(operations: &BTreeMap<Op, Metric>, counts: &OpCounts) -> BTreeMap<Metric, i64> {
    let mut out = BTreeMap::new();
    for (op, count) in counts {
        if let Some(metric) = operations.get(op) {
            *out.entry(*metric).or_insert(0) += count;
        }
        *out.entry(Metric::Requests).or_insert(0) += count;
    }
    out
}

/// One amount on one usage row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Charge {
    pub scope: String,
    pub metric: Metric,
    pub window: String,
    pub amount: i64,
}

impl Charge {
    /// Bytes and objects: what stays charged while a copy exists.
    pub(crate) fn is_occupancy(&self) -> bool {
        matches!(self.metric, Metric::Bytes | Metric::Objects)
    }
}

/// Charges under construction. Limits that share a stored window id are charged once.
#[derive(Default)]
pub(crate) struct Charges(BTreeMap<(String, Metric, String), i64>);

impl Charges {
    pub(crate) fn add(&mut self, scope: &str, limits: &[Limit], needs: &BTreeMap<Metric, i64>, now: i64) {
        for (&metric, &amount) in needs {
            if amount == 0 {
                continue;
            }
            let windows: BTreeSet<String> = if matches!(metric, Metric::Bytes | Metric::Objects) {
                [String::new()].into()
            } else {
                limits.iter().filter(|limit| limit.metric == metric).map(|limit| limit.window.stored_id(now)).collect()
            };
            for window in windows {
                *self.0.entry((scope.to_owned(), metric, window)).or_insert(0) += amount;
            }
        }
    }

    pub(crate) fn into_vec(self) -> Vec<Charge> {
        self.0.into_iter().map(|((scope, metric, window), amount)| Charge { scope, metric, window, amount }).collect()
    }
}

/// What one stored copy occupies.
pub(crate) fn occupancy(scope: &str, size: i64) -> Vec<Charge> {
    let mut charges = Charges::default();
    let needs = [(Metric::Bytes, size), (Metric::Objects, 1)].into();
    charges.add(scope, &[], &needs, 0);
    charges.into_vec()
}

/// The `transfers.charges` text.
pub(crate) fn charges_text(charges: &[Charge]) -> String {
    let rows: Value = charges
        .iter()
        .map(|c| {
            json!({
                "amount": c.amount.to_string(), "metric": c.metric.as_str(),
                "scope": c.scope, "window": c.window,
            })
        })
        .collect();
    canonical(&rows)
}

pub(crate) fn parse_charges(text: &str) -> Option<Vec<Charge>> {
    let rows: Vec<BTreeMap<String, String>> = serde_json::from_str(text).ok()?;
    rows.into_iter()
        .map(|mut row| {
            Some(Charge {
                scope: row.remove("scope")?,
                metric: Metric::parse(row.get("metric")?)?,
                window: row.remove("window")?,
                amount: row.get("amount")?.parse().ok()?,
            })
        })
        .collect()
}
