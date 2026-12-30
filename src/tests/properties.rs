//! Rules of the domain that hold for any input.

use crate::body::Body;
use crate::domain::config::{Overwrite, Policy, ProviderMode, QuotaMode, Strategy as Placement, Target};
use crate::domain::json::{canonical, sha256_hex};
use crate::domain::limits::*;
use crate::domain::listing::{Offer, Page};
use crate::domain::names::normalise_endpoint;
use crate::domain::planner::{self, Candidate, Input, Request, Usage, available};
use crate::domain::range::ByteRange;
use crate::domain::state::Kind;
use bytes::Bytes;
use futures_util::{FutureExt, StreamExt, stream};
use proptest::prelude::*;
use proptest::strategy::Strategy as Generator;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn any_window() -> impl Generator<Value = Window> {
    prop_oneof![
        Just(Window::None),
        Just(Window::Month),
        Just(Window::Day),
        (1..=28_u8).prop_map(Window::Cycle),
        (1..=90_u8).prop_map(Window::Rolling),
    ]
}

fn any_json() -> impl Generator<Value = Value> {
    let leaf = prop_oneof![
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<String>().prop_map(Value::from),
    ];
    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::from),
            prop::collection::btree_map(any::<String>(), inner, 0..4)
                .prop_map(|map| Value::Object(map.into_iter().collect())),
        ]
    })
}

fn any_strategy() -> impl Generator<Value = Placement> {
    prop_oneof![
        Just(Placement::Priority),
        Just(Placement::RoundRobin),
        Just(Placement::Weighted),
        Just(Placement::Spread),
        Just(Placement::MostRemaining),
        Just(Placement::Rendezvous),
        Just(Placement::FreeFirst),
        Just(Placement::Adaptive),
    ]
}

proptest! {
    #[test]
    fn a_window_ends_when_its_row_changes(window in any_window(), now in 0..4_200_000_000_000_i64) {
        let id = window.stored_id(now);
        let sum = window.sum_ids(now);
        prop_assert_eq!(sum.last(), Some(&id));
        prop_assert_eq!(sum.iter().collect::<BTreeSet<_>>().len(), sum.len());
        prop_assert_eq!(Window::parse(&window.to_string()), Some(window));
        if let Some(end) = window.ends_at(now) {
            prop_assert!(end > now);
            prop_assert_eq!(window.stored_id(end - 1), id.clone());
            prop_assert_ne!(window.stored_id(end), id);
        }
    }

    #[test]
    fn canonical_json_keeps_the_value(value in any_json()) {
        let text = canonical(&value);
        prop_assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), value);
    }

    #[test]
    fn a_normalised_endpoint_stays_as_it_is(
        host in "[a-zA-Z0-9.-]{1,12}", port in proptest::option::of(any::<u16>()), path in "(/[a-zA-Z0-9%]{0,4}){0,3}",
    ) {
        let port = port.map_or(String::new(), |port| format!(":{port}"));
        let endpoint = normalise_endpoint(&format!("HTTPS://{host}{port}{path}")).unwrap();
        prop_assert_eq!(normalise_endpoint(&endpoint), Some(endpoint.clone()));
        prop_assert!(!endpoint.ends_with('/') && !endpoint.ends_with(":443"));
    }

    #[test]
    fn a_range_is_a_slice(size in 0..12_u64, start in 0..14_u64, end in 0..14_u64, kind in 0..3) {
        let bytes: Vec<u64> = (0..size).collect();
        let (range, expected): (_, Vec<u64>) = match kind {
            0 => (ByteRange::Inclusive(start, end),
                bytes.iter().copied().filter(|n| *n >= start && *n <= end).collect()),
            1 => (ByteRange::From(start), bytes.iter().copied().filter(|n| *n >= start).collect()),
            _ => (ByteRange::Suffix(start), bytes.iter().rev().take(start as usize).rev().copied().collect()),
        };
        match range.resolve(size) {
            Ok((first, last)) => prop_assert_eq!(&bytes[first as usize..=last as usize], &expected[..]),
            Err(_) => prop_assert!(expected.is_empty()),
        }
    }

    #[test]
    fn pages_put_together_are_the_whole_listing(
        keys in prop::collection::btree_set("[ab/é]{1,5}", 0..30),
        prefix in "[ab/]{0,2}", delimiter in prop_oneof![Just(""), Just("/"), Just("b/")],
        limit in 1..5_usize,
    ) {
        let mut wanted_keys = Vec::new();
        let mut wanted_prefixes = Vec::new();
        for key in keys.iter().filter(|key| key.starts_with(&prefix)) {
            let rest = &key[prefix.len()..];
            match rest.find(delimiter).filter(|_| !delimiter.is_empty()) {
                Some(at) => {
                    let common = format!("{prefix}{}", &rest[..at + delimiter.len()]);
                    if wanted_prefixes.last() != Some(&common) {
                        wanted_prefixes.push(common);
                    }
                }
                None => wanted_keys.push(key.clone()),
            }
        }
        let (mut found_keys, mut found_prefixes) = (Vec::new(), Vec::new());
        let mut after = None;
        loop {
            let mut page = Page::new(&prefix, delimiter, limit, after);
            let before = found_keys.len();
            while let Some(key) = keys.iter().find(|key| {
                **key >= prefix && page.after.as_ref().is_none_or(|after| *key > after)
            }) {
                match page.offer(key) {
                    Offer::Take => found_keys.push(key.clone()),
                    Offer::Folded => {}
                    Offer::Stop => break,
                }
            }
            prop_assert!(found_keys.len() - before + page.prefixes.len() <= limit);
            found_prefixes.append(&mut page.prefixes);
            if !page.more {
                break;
            }
            after = page.after;
        }
        prop_assert_eq!(found_keys, wanted_keys);
        prop_assert_eq!(found_prefixes, wanted_prefixes);
    }

    #[test]
    fn a_body_of_the_wrong_length_never_looks_complete(
        chunks in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 0..6),
        off in -2..3_i64,
    ) {
        let content: Vec<u8> = chunks.concat();
        let declared = (content.len() as i64 + off).max(0) as u64;
        let source = stream::iter(chunks.into_iter().map(|chunk| Ok(Bytes::from(chunk))));
        let (stream, meter) = Body::stream(declared, source).metered(declared, true);
        let sent: Vec<_> = stream.collect().now_or_never().unwrap();
        let bytes: usize = sent.iter().flatten().map(Bytes::len).sum();
        if declared == content.len() as u64 {
            prop_assert_eq!(bytes, content.len());
            prop_assert_eq!(meter.digests().unwrap().sha256, sha256_hex(&content));
            prop_assert!(meter.take_fault().is_none());
        } else {
            prop_assert!((bytes as u64) < declared || declared == 0);
            prop_assert!(sent.last().unwrap().is_err());
            prop_assert!(meter.digests().is_none() && meter.take_fault().is_some());
        }
    }

    #[test]
    fn a_plan_never_goes_over_a_limit(
        strategy in any_strategy(),
        targets in prop::collection::vec(
            (0..3_u8, 0..3_u8, 1..5_u32, proptest::option::of(0..100_i64), 0..100_i64, any::<bool>()), 1..6,
        ),
        size in 0..60_i64, copies in 1..4_usize, cursor in proptest::option::of("[t0-5]{0,3}"),
        current in proptest::option::of(0..6_usize), relocate in any::<bool>(),
    ) {
        let targets: Vec<Target> = targets
            .iter()
            .enumerate()
            .map(|(index, (group, domain, weight, max, _, active))| {
                let mode = if *active { ProviderMode::Active } else { ProviderMode::Cordoned };
                let mut target = Target::blank(&format!("t{index}"), index, mode);
                target.group = format!("g{group}");
                target.domain = format!("d{domain}");
                target.weight = *weight;
                target.capabilities.insert("put".into(), Some(true));
                target.limits = max
                    .iter()
                    .map(|max| Limit { metric: Metric::Bytes, window: Window::None, max: *max, warn_percent: None })
                    .collect();
                target
            })
            // The limits describe the group: the first one of a group decides.
            .scan(BTreeMap::new(), |limits: &mut BTreeMap<String, Vec<Limit>>, mut target| {
                let shared = limits.entry(target.group.clone()).or_insert(target.limits.clone());
                target.limits.clone_from(shared);
                Some(target)
            })
            .collect();
        let mut usage = Usage::new();
        usage.insert(("g0".into(), Metric::Bytes, Window::None), 30);
        let policy = Policy {
            strategy, pool: "default".into(),
            overwrite: if relocate { Overwrite::Relocate } else { Overwrite::Pinned },
            copies, min_writes: 1, allow_deferred: true, quota_mode: QuotaMode::Conservative,
            rules: vec![], revision: "p".into(),
        };
        let empty = BTreeMap::new();
        let current = current.map(|index| vec![format!("t{index}")]);
        let input = || Input {
            now: 0, policy: &policy, usage: &usage, cursor: cursor.as_deref(),
            current: current.as_deref(),
            request: Request {
                namespace: "n", key: "k", kind: Kind::Put, mode: Mode::Stream, size,
                stored_size: size, part_size: None, content_type: "t/t", tags: &empty,
                providers: None, labels: &empty,
            },
            candidates: targets
                .iter()
                .map(|target| Candidate {
                    target, leased: 0, breaker_open: false, throttled_until: 0,
                    suspended_until: 0, sample: None,
                })
                .collect(),
        };
        let plan = planner::plan(&input()).unwrap();
        prop_assert_eq!(&planner::plan(&input()).unwrap().decision, &plan.decision);
        let chosen: Vec<&Target> = plan
            .decision
            .selected
            .iter()
            .map(|id| targets.iter().find(|target| target.id == *id).unwrap())
            .collect();
        prop_assert!(chosen.len() <= copies);
        let domains: BTreeSet<_> = chosen.iter().map(|target| &target.domain).collect();
        prop_assert_eq!(domains.len(), chosen.len());
        for target in &chosen {
            prop_assert_eq!(target.mode, ProviderMode::Active);
            let shared = chosen.iter().filter(|other| other.group == target.group).count() as i64;
            if let Some(free) = available(target, Metric::Bytes, &usage) {
                prop_assert!(shared * size <= free);
            }
        }
        if let (false, Some(current), false) = (relocate, &current, chosen.is_empty()) {
            prop_assert!(plan.decision.selected.contains(&current[0]));
            prop_assert!(plan.cursor.is_none());
        }
        if chosen.is_empty() && copies == 1 {
            prop_assert!(plan.decision.candidates.iter().all(|c| !c.eligible));
        }
    }
}

#[test]
fn an_endpoint_names_a_host() {
    for endpoint in ["https://", "https:///x", "https://:443", "HTTP://:80/x", "https://:8443", "https://a:443:443"] {
        assert_eq!(normalise_endpoint(endpoint), None, "{endpoint}");
    }
}
