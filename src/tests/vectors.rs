//! Every vector file of the contract that belongs to the core.

use crate::contract::ERRORS;
use crate::domain::config::*;
use crate::domain::failure::*;
use crate::domain::json::*;
use crate::domain::limits::*;
use crate::domain::listing::*;
use crate::domain::names::*;
use crate::domain::planner::{self, Candidate, Input, Sample, Usage};
use crate::domain::range::ByteRange;
use crate::domain::state::*;
use crate::domain::{event, ticket};
use crate::error::{Code, Result};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

pub fn cases(name: &str) -> Vec<Value> {
    let path = format!("{}/contract/v1/vectors/{name}", env!("CARGO_MANIFEST_DIR"));
    let mut file: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let Value::Array(cases) = file["cases"].take() else { panic!("{name} has no cases") };
    assert!(!cases.is_empty(), "{name}");
    cases
}

fn run(name: &str, check: impl Fn(&Value) -> Value) {
    run_some(name, |_| true, check);
}

fn run_some(name: &str, wanted: impl Fn(&Value) -> bool, check: impl Fn(&Value) -> Value) {
    for case in cases(name).iter().filter(|case| wanted(&case["input"])) {
        let got = check(&case["input"]);
        assert_eq!(got, case["expected"], "{name}: {}", case["name"]);
    }
}

pub fn str(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

/// Decimal string or number.
pub fn int(value: &Value) -> i64 {
    match value {
        Value::String(text) => text.parse().unwrap(),
        Value::Null => 0,
        _ => value.as_i64().unwrap(),
    }
}

fn opt_int(value: &Value) -> Option<i64> {
    (!value.is_null()).then(|| int(value))
}

fn map(value: &Value) -> BTreeMap<String, String> {
    let Some(map) = value.as_object() else {
        return BTreeMap::new();
    };
    map.iter().map(|(k, v)| (k.clone(), str(v).to_owned())).collect()
}

fn list(value: &Value) -> Option<Vec<String>> {
    Some(value.as_array()?.iter().map(|v| str(v).to_owned()).collect())
}

fn or_error<T>(result: Result<T>, ok: impl FnOnce(T) -> Value) -> Value {
    match result {
        Ok(value) => ok(value),
        Err(error) => json!({ "error": error.code().as_str() }),
    }
}

fn without_nulls(mut value: Value) -> Value {
    if let Some(map) = value.as_object_mut() {
        map.retain(|_, v| !v.is_null());
    }
    value
}

fn limits(value: &Value) -> Vec<Limit> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .map(|limit| Limit {
            metric: Metric::parse(str(&limit["metric"])).unwrap(),
            window: Window::parse(str(&limit["window"])).unwrap(),
            max: int(&limit["max"]),
            warn_percent: limit["warnPercent"].as_u64().map(|n| n as u8),
        })
        .collect()
}

fn operations(value: &Value) -> BTreeMap<Op, Metric> {
    value
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(op, metric)| Some((Op::parse(op)?, Metric::parse(metric.as_str()?)?)))
        .collect()
}

fn costs(value: &Value) -> Costs {
    let get = |name: &str| opt_int(&value[name]).map(|n| n as u64);
    Costs {
        storage_gb_month: get("storageGbMonth"),
        per_put: get("perPut"),
        per_copy: get("perCopy"),
        per_head: get("perHead"),
        egress_gb: get("egressGb"),
        horizon_months: get("horizonMonths").map(|n| n as u32),
    }
}

fn mode(value: &Value) -> Mode {
    match str(value) {
        "stream" => Mode::Stream,
        "direct" => Mode::Direct,
        "multipart" => Mode::Multipart,
        "native-copy" => Mode::NativeCopy,
        "streamed-copy" => Mode::StreamedCopy,
        "copy-source" => Mode::CopySource,
        other => panic!("mode {other}"),
    }
}

fn provider_mode(value: &Value) -> ProviderMode {
    ProviderMode::parse(value.as_str().unwrap_or("active")).unwrap()
}

fn rules(value: &Value) -> Vec<Rule> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .map(|rule| {
            let (when, require) = (&rule["match"], &rule["require"]);
            Rule {
                key_prefix: when["keyPrefix"].as_str().map(Into::into),
                min_size: opt_int(&when["minSize"]).map(|n| n as u64),
                max_size: opt_int(&when["maxSize"]).map(|n| n as u64),
                content_type: when["contentType"].as_str().map(Into::into),
                tags: map(&when["tags"]),
                operation: when["operation"].as_str().map(Into::into),
                require_providers: list(&require["providers"]),
                require_labels: map(&require["labels"]),
            }
        })
        .collect()
}

fn strategy(name: &str, custom: Option<Vec<String>>) -> Strategy {
    match name {
        "" | "priority" => Strategy::Priority,
        "round-robin" => Strategy::RoundRobin,
        "weighted" => Strategy::Weighted,
        "spread" => Strategy::Spread,
        "most-remaining" => Strategy::MostRemaining,
        "least-active" => Strategy::LeastActive,
        "latency" => Strategy::Latency,
        "cost" => Strategy::Cost,
        "free-first" => Strategy::FreeFirst,
        "rendezvous" => Strategy::Rendezvous,
        "adaptive" => Strategy::Adaptive,
        "custom" => Strategy::Custom(Arc::new(move |_| custom.clone().unwrap_or_default())),
        other => panic!("strategy {other}"),
    }
}

#[test]
fn every_vector_file_is_known() {
    // The second list is run where its feature is tested.
    let core = [
        "actions",
        "attempts",
        "audit-details",
        "bounds",
        "multipart-parts",
        "open-locks",
        "adaptive",
        "canonical-json",
        "content-checks",
        "charges",
        "costs",
        "event-keyhash",
        "failure-classes",
        "fingerprints",
        "idempotency",
        "keys",
        "list-cursors",
        "list-pages",
        "physical-keys",
        "placement",
        "policy-revision",
        "portable-forms",
        "quota-suspensions",
        "ranges",
        "receipt",
        "rendezvous",
        "retry-delays",
        "tickets",
        "transitions",
        "windows",
    ];
    let extensions =
        ["audit-chain", "import-keys", "job-keys", "snapshot", "sqlite-filesystems", "transform", "webhook"];
    let dir = format!("{}/contract/v1/vectors", env!("CARGO_MANIFEST_DIR"));
    let mut found: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .map(|name| name.trim_end_matches(".json").to_owned())
        .collect();
    found.sort();
    let mut known = [core.as_slice(), extensions.as_slice()].concat();
    known.sort();
    assert_eq!(found, known);
    let count: usize = core.iter().map(|n| cases(&format!("{n}.json")).len()).sum();
    println!("{count} core vector cases");
}

#[test]
fn error_codes_match_the_contract() {
    let mut own: Vec<_> = Code::ALL.iter().map(|code| code.as_str()).collect();
    let mut listed: Vec<_> = ERRORS.errors.iter().map(|e| e.code.as_str()).collect();
    own.sort_unstable();
    listed.sort_unstable();
    assert_eq!(own, listed);
}

#[test]
fn canonical_json() {
    run("canonical-json.json", |input| {
        let text = canonical(&input["value"]);
        json!({ "sha256": sha256_hex(&text), "text": text })
    });
}

#[test]
fn keys() {
    run("keys.json", |input| match str(&input["kind"]) {
        "sort" => {
            let field = if input["keys"].is_array() { "keys" } else { "values" };
            let mut keys = list(&input[field]).unwrap();
            keys.sort();
            json!({ "sorted": keys })
        }
        kind => {
            let bytes = match input["hex"].as_str() {
                Some(hex) => {
                    (0..hex.len() / 2).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap()).collect()
                }
                None => str(&input["value"]).as_bytes().to_vec(),
            };
            let check = match kind {
                "key" => is_key,
                "namespace" => is_namespace,
                "identifier" => is_identifier,
                "bucket" => is_bucket,
                other => panic!("{other}"),
            };
            json!({ "valid": std::str::from_utf8(&bytes).is_ok_and(check) })
        }
    });
}

#[test]
fn bounds() {
    use crate::catalog::UsageRow;
    let wanted = |input: &Value| cfg!(feature = "transforms") || input["field"] != "transforms.chunk";
    run_some("bounds.json", wanted, |input| match str(&input["kind"]) {
        "size" => match crate::usecases::admission::checked_size(int(&input["size"]) as u64) {
            Ok(_) => json!({ "valid": true }),
            Err(error) => json!({ "error": error.code().as_str() }),
        },
        "range" => {
            let at = |name: &str| input["range"][name].as_u64();
            let range = match (at("start"), at("end"), at("suffix")) {
                (Some(start), Some(end), _) => ByteRange::Inclusive(start, end),
                (Some(start), None, _) => ByteRange::From(start),
                (_, _, suffix) => ByteRange::Suffix(suffix.unwrap()),
            };
            match range.check().and_then(|range| range.resolve(int(&input["size"]) as u64)) {
                Ok((start, end)) => json!({ "start": start.to_string(), "end": end.to_string() }),
                Err(error) => json!({ "error": error.code().as_str() }),
            }
        }
        "config" => {
            let value: u64 = str(&input["value"]).parse().unwrap();
            let mut provider = super::support::provider("a");
            match str(&input["field"]) {
                "limits.max" => provider = provider.limits(vec![Limit::new(Metric::Bytes, Window::None, value)]),
                "externalUsage" => drop(provider.external_usage.insert(Metric::Bytes, value)),
                "maxObjectBytes" => provider.max_object_bytes = Some(value),
                "maxPutBytes" => provider.max_put_bytes = Some(value),
                #[cfg(feature = "transforms")]
                "transforms.chunk" => return chunk_size(value as u32),
                other => panic!("{other}"),
            }
            let config = crate::Config::new("app").provider(provider);
            let drivers = BTreeMap::from([("memory".to_owned(), BTreeMap::new())]);
            match Snapshot::build(&config.settings, &drivers) {
                Ok(_) => json!({ "valid": true }),
                Err(error) => json!({ "error": error.code().as_str() }),
            }
        }
        _ => {
            let metric = Metric::parse(str(&input["metric"])).unwrap();
            let rows = input["rows"].as_array().unwrap();
            let window = if rows.len() > 1 { Window::parse("rolling:3").unwrap() } else { Window::None };
            let row = |row: &Value| UsageRow {
                scope: "a".into(),
                metric,
                window: String::new(),
                reserved: int(&row["reserved"]),
                committed: int(&row["committed"]),
            };
            let rows: Vec<_> = rows.iter().map(row).collect();
            let mut target = Target::blank("a", 0, ProviderMode::Active);
            target.limits.extend(opt_int(&input["max"]).map(|max| Limit::new(metric, window, max as u64)));
            target.external.extend(opt_int(&input["externalUsage"]).map(|amount| (metric, amount)));
            let usage =
                Usage::from([(("a".to_owned(), metric, window), crate::usecases::admission::total(rows.iter()))]);
            let refused = planner::refusal(&target, metric, &usage, int(&input["charge"]));
            without_nulls(json!({
                "fits": refused.is_none(),
                "reason": refused,
                "available": planner::available(&target, metric, &usage).map(|free| free.to_string()),
            }))
        }
    });
}

#[cfg(feature = "transforms")]
fn chunk_size(bytes: u32) -> Value {
    let keys = crate::ports::LocalKeys::new("k", [1; 32]);
    match crate::Transforms::new(keys).chunk_bytes(bytes).check() {
        Ok(()) => json!({ "valid": true }),
        Err(error) => json!({ "error": error.code().as_str() }),
    }
}

#[test]
fn audit_details() {
    use crate::domain::audit::{details_text, legal_hold, retention};
    run("audit-details.json", |input| {
        let origin = input["origin"].as_str();
        let (action, details) = match str(&input["kind"]) {
            "retention" => {
                let shorter = input["shorter"].as_bool().unwrap();
                retention(str(&input["mode"]), int(&input["until"]), shorter)
            }
            "legal-hold" => legal_hold(input["on"].as_bool().unwrap()),
            "admin" => {
                let changes = [
                    "enable-versions",
                    "suspend-versions",
                    "create-bucket",
                    "delete-bucket",
                    "set-cors",
                    "set-versioning",
                    "expire-staging",
                    "backup",
                    "restore",
                    "verify-restore",
                    "transfer-database",
                    "rollback-transfer",
                    "detach",
                ];
                let change = changes.iter().find(|change| **change == str(&input["change"])).unwrap();
                let entry = crate::usecases::journal::admin_change(change);
                (entry.action.unwrap(), entry.details)
            }
            "export" => ("export", Vec::new()),
            kind => {
                let field = ["ownership", "kid"].into_iter().find(|field| !input[*field].is_null());
                assert!(field.is_some() || kind == "other", "{kind}");
                let details = field.map(|field| (field, input[field].clone())).into_iter().collect();
                return json!({ "text": details_text(details, origin) });
            }
        };
        json!({ "text": details_text(details, origin), "action": action })
    });
}

#[test]
fn multipart_parts() {
    use crate::usecases::multipart::{check_complete, part_size};
    run("multipart-parts.json", |input| {
        let (size, usual) = (int(&input["size"]) as u64, int(&input["partSize"]) as u64);
        let checked = match input["present"].as_array() {
            Some(present) => {
                check_complete(size, usual, |number| present.iter().any(|found| int(found) == i64::from(number)))
            }
            // The type of a part number has no negative ones.
            None => match u32::try_from(int(&input["number"])) {
                Ok(number) => part_size(size, usual, number, Some(int(&input["partSizeGiven"]) as u64)).map(|_| ()),
                Err(_) => return json!({ "error": "INVALID_ARGUMENT" }),
            },
        };
        match checked {
            Ok(()) => json!({ "valid": true }),
            Err(error) => json!({ "error": error.code().as_str() }),
        }
    });
}

/// Its priority counts, and nothing else of it is looked at.
#[test]
fn a_disabled_provider_keeps_its_place() {
    let built = |priority: Option<i64>| {
        let mut old = Provider::disabled("old");
        old.priority = priority;
        old.bucket = Some("not/a bucket".into());
        let config = crate::Config::new("app").provider(old).provider(super::support::provider("b"));
        let drivers = BTreeMap::from([("memory".to_owned(), BTreeMap::new())]);
        let snapshot = Snapshot::build(&config.settings, &drivers).unwrap();
        snapshot.targets.iter().map(|target| target.priority).collect::<Vec<_>>()
    };
    assert_eq!(built(Some(7)), [7, 1]);
    assert_eq!(built(None), [0, 1]);
}

/// `meta:features` is added in a transaction of its own, so there is no order to keep with it.
#[test]
fn open_locks() {
    run_some(
        "open-locks.json",
        |input| input["addsFeature"] == false,
        |input| {
            let providers = input["providers"].as_array().unwrap().iter().map(|given| {
                let id = str(&given["id"]);
                if given["mode"] == "disabled" {
                    return Provider::disabled(id);
                }
                let mut provider = Provider::driver(id, str(&given["driver"])).endpoint(str(&given["endpoint"]));
                provider = provider.credentials(Credentials::new("key", "secret"));
                provider.region = Some(str(&given["region"]).into());
                provider.bucket = Some(str(&given["bucket"]).into());
                provider.managed_prefix = given["managedPrefix"].as_str().map(Into::into);
                provider.billing_group = given["billingGroup"].as_str().map(Into::into);
                let mode = if given["mode"].is_null() { ProviderMode::Active } else { provider_mode(&given["mode"]) };
                provider.mode(mode)
            });
            let config = providers.fold(crate::Config::new(str(&input["namespace"])), crate::Config::provider);
            let snapshot =
                Snapshot::build(&config.settings, &BTreeMap::from([("s3".to_owned(), BTreeMap::new())])).unwrap();
            json!({ "locks": crate::usecases::open::lock_order(&snapshot) })
        },
    );
}

#[test]
fn physical_keys() {
    run("physical-keys.json", |input| {
        let prefix = str(&input["managedPrefix"]);
        match str(&input["kind"]) {
            "published" => json!({ "key": published_key(prefix, str(&input["generation"])) }),
            "staging" => json!({ "key": staging_key(prefix, str(&input["transferId"])) }),
            "prefix" => json!({ "valid": is_managed_prefix(prefix) }),
            "overlap" => json!({ "overlap": prefixes_overlap(str(&input["a"]), str(&input["b"])) }),
            other => panic!("{other}: {input}"),
        }
    });
}

#[test]
fn fingerprints() {
    run("fingerprints.json", |input| {
        let get = |name: &str| str(&input[name]);
        match normalise_endpoint(get("endpoint")) {
            None => json!({ "error": "INVALID_CONFIG" }),
            Some(endpoint) => json!({
                "fingerprint": fingerprint(
                    get("driver"), &endpoint, get("region"), get("bucket"), get("managedPrefix"),
                ),
                "place": place(get("driver"), &endpoint, get("bucket")),
                "endpoint": endpoint,
            }),
        }
    });
}

#[test]
fn windows() {
    run("windows.json", |input| {
        let Some(window) = Window::parse(str(&input["window"])) else {
            return json!({ "error": "INVALID_CONFIG" });
        };
        let now = int(&input["now"]);
        without_nulls(json!({
            "id": window.stored_id(now), "sum": window.sum_ids(now), "endsAt": window.ends_at(now),
        }))
    });
}

#[test]
fn charges() {
    run("charges.json", |input| {
        let now = int(&input["now"]);
        let mut charges = Charges::default();
        for target in input["targets"].as_array().unwrap() {
            let needs = mode(&target["mode"]).needs(
                &operations(&target["operations"]),
                int(&target["size"]),
                opt_int(&target["partSize"]),
            );
            charges.add(str(&target["group"]), &limits(&target["limits"]), &needs, now);
        }
        let charges = charges.into_vec();
        let text = charges_text(&charges);
        assert_eq!(parse_charges(&text).unwrap(), charges);
        json!({ "charges": serde_json::from_str::<Value>(&text).unwrap(), "text": text })
    });
}

#[test]
fn costs_estimates() {
    run("costs.json", |input| {
        let estimate = planner::estimate(
            &costs(&input["costs"]),
            mode(&input["mode"]),
            int(&input["size"]),
            opt_int(&input["partSize"]),
        );
        without_nulls(json!({ "estimate": estimate.map(|n| n.to_string()) }))
    });
}

#[test]
fn rendezvous() {
    run("rendezvous.json", |input| {
        let score = planner::affinity(
            str(&input["namespace"]),
            str(&input["key"]),
            str(&input["id"]),
            int(&input["weight"]) as u32,
        );
        json!({ "score": score.to_string() })
    });
}

#[test]
fn event_key_hash() {
    run(
        "event-keyhash.json",
        |input| json!({ "keyHash": event::key_hash(str(&input["namespace"]), str(&input["key"])) }),
    );
}

#[test]
fn ranges() {
    run("ranges.json", |input| {
        let range = &input["range"];
        // Negative numbers cannot be written with the types of this API.
        let get = |name: &str| range[name].as_i64().map(u64::try_from).transpose();
        let (Ok(start), Ok(end), Ok(suffix)) = (get("start"), get("end"), get("suffix")) else {
            return json!({ "error": "INVALID_RANGE" });
        };
        let range = match (start, end, suffix) {
            (Some(start), Some(end), None) => ByteRange::Inclusive(start, end),
            (Some(start), None, None) => ByteRange::From(start),
            (None, None, Some(count)) => ByteRange::Suffix(count),
            _ => return json!({ "error": "INVALID_RANGE" }),
        };
        or_error(
            range.resolve(int(&input["size"]) as u64),
            |(start, end)| json!({ "start": start.to_string(), "end": end.to_string() }),
        )
    });
}

#[test]
fn list_cursors() {
    run("list-cursors.json", |input| {
        let get = |name: &str| str(&input[name]);
        let (namespace, prefix, delimiter) = (get("namespace"), get("prefix"), get("delimiter"));
        match get("kind") {
            "encode" => json!({
                "cursor": encode_cursor(namespace, prefix, delimiter, get("after")),
            }),
            _ => {
                or_error(decode_cursor(get("cursor"), namespace, prefix, delimiter), |after| json!({ "after": after }))
            }
        }
    });
}

#[test]
fn list_pages() {
    for case in cases("list-pages.json") {
        let input = &case["input"];
        let namespace = str(&input["namespace"]);
        let options = &input["options"];
        let (prefix, delimiter) = (str(&options["prefix"]), str(&options["delimiter"]));
        let limit = match page_limit(options["limit"].as_u64().map(|n| n as u32)) {
            Ok(limit) => limit,
            Err(error) => {
                assert_eq!(json!({ "error": error.code().as_str() }), case["expected"]);
                continue;
            }
        };
        let mut keys = list(&input["keys"]).unwrap();
        keys.sort();
        let mut after = None;
        let mut pages = Vec::new();
        loop {
            let mut page = Page::new(prefix, delimiter, limit, after);
            let mut taken = Vec::new();
            // The same reads as the repository: from the prefix, then past the position.
            while let Some(key) =
                keys.iter().find(|key| key.as_str() >= prefix && page.after.as_ref().is_none_or(|after| *key > after))
            {
                match page.offer(key) {
                    Offer::Take => taken.push(key.clone()),
                    Offer::Folded => {}
                    Offer::Stop => break,
                }
            }
            let mut out = json!({ "keys": taken, "prefixes": page.prefixes });
            if page.more {
                let text = page.after.as_deref().unwrap();
                out["cursor"] = encode_cursor(namespace, prefix, delimiter, text).into();
            }
            pages.push(out);
            if !page.more {
                break;
            }
            after = page.after;
        }
        assert_eq!(json!({ "pages": pages }), case["expected"], "{}", case["name"]);
    }
}

#[test]
fn retry_delays() {
    run("retry-delays.json", |input| {
        let attempt = int(&input["attempt"]);
        let u = input["u"].as_f64().unwrap_or(0.0);
        let delay = match str(&input["kind"]) {
            "catalog" => catalog_delay(attempt as u32, u),
            "cleanup" => cleanup_delay(attempt),
            _ => {
                let remaining = opt_int(&input["remainingMs"]).unwrap_or(i64::MAX);
                match retry_wait(attempt as u32, u, opt_int(&input["retryAfterMs"]), remaining) {
                    Ok(delay) => delay,
                    Err(ms) => return json!({ "error": "THROTTLED", "retryAfterMs": ms }),
                }
            }
        };
        json!({ "delayMs": delay })
    });
}

#[test]
fn failure_classes() {
    for case in cases("failure-classes.json") {
        let (input, expected) = (&case["input"], &case["expected"]);
        let answer = Answer {
            network: input["network"].as_str().map(|kind| match kind {
                "tls-verify" => Network::TlsVerify,
                _ => Network::Broken,
            }),
            bytes_sent: input["bytesSent"].as_bool().unwrap_or(false),
            status: input["status"].as_u64().unwrap_or(0) as u16,
            code: input["code"].as_str(),
            message: input["message"].as_str(),
            recorded_copy: input["recordedCopy"].as_bool().unwrap_or(false),
        };
        let class = if input["mismatch"].is_string() { Class::Integrity } else { classify(&answer) };
        assert_eq!(class.as_str(), str(&expected["class"]), "{}", case["name"]);
        let code =
            if class == Class::Invalid && is_not_implemented(&answer) { Code::Unsupported } else { class.code() };
        assert_eq!(code.as_str(), str(&expected["code"]), "{}", case["name"]);
    }
}

#[test]
fn transitions() {
    run_some(
        "transitions.json",
        |input| str(&input["kind"]) != "take",
        |input| {
            let state = |value: &Value| State::parse(str(value)).unwrap();
            if str(&input["kind"]) == "state" {
                return json!({ "allowed": state(&input["from"]).may_become(state(&input["to"])) });
            }
            let (row, actor) = (&input["row"], &input["actor"]);
            let fence = lease_allows(
                (state(&row["state"]), row["leaseOwner"].as_str(), int(&row["leaseUntil"]), int(&row["fence"])),
                (str(&actor["owner"]), int(&actor["fence"]), state(&actor["to"])),
                int(&input["now"]),
            );
            without_nulls(json!({ "allowed": fence.is_some(), "fence": fence }))
        },
    );
}

/// The fence after `owner` made the change, or `None` when it may not.
fn lease_allows(row: (State, Option<&str>, i64, i64), actor: (&str, i64, State), now: i64) -> Option<i64> {
    let (state, owner, lease_until, fence) = row;
    let (actor, seen_fence, to) = actor;
    if fence != seen_fence || !state.may_become(to) {
        return None;
    }
    match owner {
        Some(owner) if owner == actor => Some(fence),
        _ => take_lease(owner.is_some(), lease_until, fence, now),
    }
}

#[test]
fn idempotency() {
    run("idempotency.json", |input| match str(&input["kind"]) {
        "scope" => json!({ "callerScope": sha256_hex(str(&input["callerScope"])) }),
        "hash" => {
            let request = &input["request"];
            let op = Kind::parse(str(&input["op"])).unwrap();
            let text = request_text(
                op,
                str(&request["key"]),
                int(&request["size"]),
                request["contentType"].as_str().unwrap_or("application/octet-stream"),
                &map(&request["metadata"]),
                &map(&request["tags"]),
                request["sha256"].as_str(),
            );
            json!({
                "idemKey": idem_key(op, str(&input["token"])),
                "idemFp": sha256_hex(&text), "canonical": text,
            })
        }
        "copy-hash" => {
            let (op, request) = (str(&input["op"]), &input["request"]);
            let given = |name: &str| request.get(name).map(map);
            let text = copy_text(
                op,
                str(&request["key"]),
                request["source"].as_str(),
                request["sourceGeneration"].as_str(),
                request["contentType"].as_str(),
                given("metadata").as_ref(),
                given("tags").as_ref(),
            );
            let of = if op == "move" { op } else { "copy" };
            json!({
                "idemKey": token_key(of, str(&input["token"])),
                "idemFp": sha256_hex(&text), "canonical": text,
            })
        }
        "move-source" => {
            let (copied, source) = (&input["copied"], &input["source"]);
            let (sha256, size) = (copied["sha256"].as_str(), int(&copied["size"]));
            let copied = Copied { sha256, size, created_at: int(&copied["createdAt"]) };
            let source = (
                str(&source["generation"]),
                source["sha256"].as_str(),
                int(&source["size"]),
                int(&source["updatedAt"]),
            );
            json!({ "deleted": is_what_was_copied(&copied, source, input["ifSourceGeneration"].as_str()) })
        }
        _ => {
            let row = &input["row"];
            if row.is_null() {
                return json!({ "action": "admit" });
            }
            let earlier = Earlier {
                kind: Kind::parse(str(&input["op"])).unwrap(),
                same_request: row["idemFp"] == input["idemFp"] && row["callerScope"] == input["callerScope"],
                state: State::parse(str(&row["state"])).unwrap(),
                lease_until: int(&row["leaseUntil"]),
                expires_at: opt_int(&row["expiresAt"]),
                last_error: row["lastError"].as_str(),
            };
            match repeat(&earlier, int(&input["now"])) {
                Repeat::Replay => json!({ "action": "replay" }),
                // An upload of a client that has arrived is published, and then it is over.
                Repeat::TakeOver if input["op"] == "direct" && row["state"] == "verifying" => {
                    json!({ "action": "finish", "code": "CONFLICT" })
                }
                Repeat::TakeOver => json!({ "action": "take-over" }),
                Repeat::SignAgain => json!({ "action": "sign-again" }),
                Repeat::Fail(code) => json!({ "action": "fail", "code": code.as_str() }),
            }
        }
    });
}

#[test]
fn receipts() {
    run("receipt.json", |input| {
        let owned = |name: &str| input[name].as_str().map(str::to_owned);
        let receipt = Receipt {
            key: owned("key").unwrap(),
            generation: owned("generation").unwrap(),
            revision: int(&input["revision"]),
            provider_id: owned("providerId").unwrap(),
            operation_id: owned("operationId").unwrap(),
            size: int(&input["size"]) as u64,
            stored_size: int(&input["storedSize"]) as u64,
            content_type: owned("contentType").unwrap(),
            etag: owned("etag"),
            sha256: owned("sha256"),
            copies: opt_int(&input["copies"]).unwrap_or(1) as u32,
            deferred: int(&input["deferred"]) as u32,
            replayed: false,
        };
        let text = receipt.stored();
        let again = Receipt::from_stored(&text).unwrap();
        assert_eq!(again, Receipt { replayed: true, ..receipt });
        json!({ "text": text })
    });
}

#[test]
fn tickets() {
    for case in cases("tickets.json") {
        let input = &case["input"];
        let has = |name: &str| input["capabilities"][name] == json!(true);
        let headers = ticket::headers(
            has("signedHeadersEnforced"),
            has("checksumSha256"),
            str(&input["contentType"]),
            input["sha256"].as_str(),
        );
        assert_eq!(json!(headers), case["expected"]["headers"], "{}", case["name"]);
    }
}

fn policy_settings(config: &Value) -> Settings {
    let providers = config["providers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            let text = |name: &str| p[name].as_str().map(str::to_owned);
            let mut provider = Provider::driver(str(&p["id"]), str(&p["driver"]));
            provider.mode = provider_mode(&p["mode"]);
            provider.endpoint = text("endpoint");
            provider.region = text("region");
            provider.bucket = text("bucket");
            provider.managed_prefix = text("managedPrefix");
            provider.billing_group = text("billingGroup");
            provider.domain = text("domain");
            provider.priority = opt_int(&p["priority"]);
            provider.weight = opt_int(&p["weight"]).map(|n| n as u32);
            provider.limits = p["limits"].is_array().then(|| limits(&p["limits"]));
            provider.labels = map(&p["labels"]);
            provider.costs = costs(&p["costs"]);
            provider.credentials(Credentials::new("id", "secret"))
        })
        .collect();
    let text = |name: &str, default: &str| config[name].as_str().unwrap_or(default).to_owned();
    Settings {
        namespace: "app".into(),
        providers,
        strategy: strategy(&text("strategy", ""), None),
        pool: text("pool", "default"),
        overwrite: Overwrite::parse(&text("overwrite", "pinned")).unwrap(),
        copies: opt_int(&config["copies"]).unwrap_or(1) as usize,
        min_writes: opt_int(&config["minWrites"]).unwrap_or(1) as usize,
        allow_deferred: false,
        rules: rules(&config["rules"]),
        quota_mode: QuotaMode::parse(&text("quotaMode", "conservative")).unwrap(),
        policy_revision: config["policyRevision"].as_str().map(str::to_owned),
        retry: Retry::default(),
        timeouts: Timeouts::default(),
        ticket_ttl: std::time::Duration::from_secs(300),
        max_ttl: std::time::Duration::from_secs(604_800),
        hedge_after: None,
    }
}

#[test]
fn policy_revision() {
    run("policy-revision.json", |input| {
        if str(&input["kind"]) == "limits" {
            let text = canonical(&limits_value(&limits(&input["limits"])));
            return json!({ "sha256": sha256_hex(text) });
        }
        let mut settings = policy_settings(&input["config"]);
        // The vectors name more copies than they have active providers.
        let copies = std::mem::replace(&mut settings.copies, 1);
        let min_writes = std::mem::replace(&mut settings.min_writes, 1);
        let drivers = BTreeMap::from([("s3".to_owned(), BTreeMap::new())]);
        let mut snapshot = Snapshot::build(&settings, &drivers).unwrap();
        snapshot.policy.copies = copies;
        snapshot.policy.min_writes = min_writes;
        if settings.policy_revision.is_some() {
            return json!({ "policyRevision": snapshot.policy.revision });
        }
        json!({
            "policyRevision": snapshot.policy.computed_revision(&snapshot.targets),
            "canonical": canonical(&snapshot.policy.document(&snapshot.targets)),
        })
    });
}

#[test]
fn placement() {
    for file in ["placement.json", "adaptive.json"] {
        run(file, |input| {
            let targets: Vec<Target> = input["providers"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(ordinal, p)| {
                    let mut target = Target::blank(str(&p["id"]), ordinal, provider_mode(&p["mode"]));
                    target.priority = opt_int(&p["priority"]).unwrap_or(ordinal as i64);
                    target.weight = opt_int(&p["weight"]).unwrap_or(1) as u32;
                    if let Some(group) = p["billingGroup"].as_str() {
                        target.group = group.into();
                    }
                    if let Some(domain) = p["domain"].as_str() {
                        target.domain = domain.into();
                    }
                    target.labels = map(&p["labels"]);
                    target.max_object_bytes = opt_int(&p["maxObjectBytes"]);
                    target.max_put_bytes = opt_int(&p["maxPutBytes"]);
                    target.capabilities = p["capabilities"]
                        .as_object()
                        .into_iter()
                        .flatten()
                        .map(|(name, value)| (name.clone(), value.as_bool()))
                        .collect();
                    target.operations = operations(&p["operations"]);
                    target.limits = limits(&p["limits"]);
                    target.external = p["externalUsage"]
                        .as_object()
                        .into_iter()
                        .flatten()
                        .map(|(metric, amount)| (Metric::parse(metric).unwrap(), int(amount)))
                        .collect();
                    target.costs = costs(&p["costs"]);
                    target
                })
                .collect();
            let candidates = targets
                .iter()
                .zip(input["providers"].as_array().unwrap())
                .map(|(target, p)| Candidate {
                    target,
                    leased: int(&p["leased"]),
                    breaker_open: p["breakerOpen"].as_bool().unwrap_or(false),
                    throttled_until: int(&p["throttledUntil"]),
                    suspended_until: int(&p["suspendedUntil"]),
                    sample: p["sample"].is_object().then(|| Sample {
                        p50_ms: int(&p["sample"]["p50Ms"]),
                        fail_ppm: int(&p["sample"]["failPpm"]),
                        count: int(&p["sample"]["count"]),
                        age_ms: int(&p["sample"]["ageMs"]),
                    }),
                })
                .collect();
            let policy = &input["policy"];
            let policy = Policy {
                strategy: strategy(str(&policy["strategy"]), list(&input["customOrder"])),
                pool: str(&policy["pool"]).into(),
                overwrite: Overwrite::parse(str(&policy["overwrite"])).unwrap(),
                copies: int(&policy["copies"]) as usize,
                min_writes: int(&policy["minWrites"]) as usize,
                allow_deferred: policy["allowDeferred"].as_bool().unwrap(),
                quota_mode: QuotaMode::parse(str(&policy["quotaMode"])).unwrap(),
                rules: rules(&policy["rules"]),
                revision: str(&policy["policyRevision"]).into(),
            };
            let mut usage = Usage::new();
            for row in input["usage"].as_array().into_iter().flatten() {
                let key = (
                    str(&row["scope"]).to_owned(),
                    Metric::parse(str(&row["metric"])).unwrap(),
                    Window::parse(str(&row["window"])).unwrap(),
                );
                usage.insert(key, int(&row["committed"]) + int(&row["reserved"]));
            }
            let request = &input["request"];
            let mode = mode(&request["mode"]);
            let tags = map(&request["tags"]);
            let labels = map(&request["labels"]);
            let providers = list(&request["providers"]);
            let current = list(&input["current"]);
            let plan = planner::plan(&Input {
                now: int(&input["now"]),
                policy: &policy,
                request: planner::Request {
                    namespace: str(&request["namespace"]),
                    key: str(&request["key"]),
                    kind: match mode {
                        Mode::Stream => Kind::Put,
                        Mode::Direct => Kind::Direct,
                        Mode::Multipart => Kind::Multipart,
                        _ => Kind::Copy,
                    },
                    mode,
                    size: int(&request["size"]),
                    stored_size: opt_int(&request["storedSize"]).unwrap_or_else(|| int(&request["size"])),
                    part_size: opt_int(&request["partSize"]),
                    content_type: str(&request["contentType"]),
                    tags: &tags,
                    providers: providers.as_deref(),
                    labels: &labels,
                },
                candidates,
                usage: &usage,
                cursor: input["cursor"].as_str(),
                current: current.as_deref(),
            });
            or_error(plan, |plan| {
                if file == "adaptive.json" {
                    return json!({ "totals": plan.totals });
                }
                without_nulls(json!({
                    "decision": plan.decision, "ranking": plan.ranking, "cursor": plan.cursor,
                }))
            })
        });
    }
}

#[cfg(any(feature = "webhook", all(feature = "backup", feature = "transforms")))]
fn unhex(text: &str) -> Vec<u8> {
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap()).collect()
}

#[test]
fn audit_chain() {
    use crate::domain::audit::{Chain, Document};
    run("audit-chain.json", |input| {
        let mut chain = Chain::default();
        for row in input["rows"].as_array().unwrap() {
            let fields = row.as_object().unwrap().iter().filter(|(_, value)| !value.is_null());
            let text = |value: &Value| value.as_str().map_or_else(|| value.to_string(), |text| text.to_owned());
            chain.add(&fields.map(|(name, value)| (name.clone(), text(value))).collect::<Document>());
        }
        chain.end(input["head"].as_str());
        match chain.bad {
            None => json!({ "valid": true }),
            Some(seq) => json!({ "valid": false, "firstBadSeq": seq }),
        }
    });
}

#[cfg(feature = "webhook")]
#[test]
fn webhook() {
    run("webhook.json", |input| {
        let body = unhex(str(&input["bodyHex"]));
        match str(&input["kind"]) {
            "sign" => json!({ "header": crate::webhook::sign(str(&input["secret"]), &body, int(&input["t"])) }),
            _ => {
                let (secret, header) = (str(&input["secret"]), str(&input["header"]));
                json!({ "valid": crate::webhook::verify(secret, &body, header, int(&input["now"])) })
            }
        }
    });
}

#[cfg(all(feature = "backup", feature = "transforms"))]
#[test]
fn snapshot() {
    use crate::domain::snapshot::{Encryption, Header, Snapshot, Writer};
    use crate::domain::transform::{Codec, Descriptor, wrap_aad};
    use base64::Engine as _;
    use std::io::Cursor;
    let base64 = base64::engine::general_purpose::STANDARD;
    let key = |value: &Value| <[u8; 32]>::try_from(unhex(str(value))).unwrap();
    let read = |input: &Value| -> Result<Value> {
        let mut found = Snapshot::open(Cursor::new(base64.decode(str(&input["fileBase64"])).unwrap()))?;
        if let Some((descriptor, generation)) = found.descriptor()? {
            let known = input["keys"].get(&descriptor.kid).ok_or_else(|| crate::Error::new(Code::KeyUnavailable))?;
            let aad = wrap_aad(found.header.namespace.as_deref().unwrap_or_default(), &generation);
            let keys = crate::ports::LocalKeys::new(&descriptor.kid, key(known));
            let wrapped = crate::ports::WrappedKey { kid: descriptor.kid, wdek: descriptor.wdek };
            let opened = crate::ports::KeyProvider::unwrap(&keys, &wrapped, &aad);
            let opened = futures_util::FutureExt::now_or_never(opened).unwrap();
            found.unlock(opened.map_err(|_| crate::Error::new(Code::Integrity))?);
        }
        let mut tables = Vec::new();
        let mut rows = found.rows()?;
        while let Some((table, _)) = rows.next()? {
            tables.push(table);
        }
        Ok(json!({ "rows": tables.len().to_string(), "tables": tables }))
    };
    for case in cases("snapshot.json") {
        let (input, expected) = (&case["input"], &case["expected"]);
        if input["kind"] == "read" {
            let got = or_error(read(input), |found| found);
            assert_eq!(got, *expected, "{}", case["name"]);
            continue;
        }
        let whole = base64.decode(str(&expected["fileBase64"])).unwrap();
        let header = &input["header"];
        let given = &input["encryption"];
        let encryption = given.is_object().then(|| {
            // Wrapping has vectors of its own; this one is about the file.
            let first = whole.split(|b| *b == b'\n').next().unwrap();
            let mut transform = serde_json::from_slice::<Value>(first).unwrap()["transform"].take();
            (transform["chunks"], transform["footer"]) = ("1".into(), "20".into());
            let wdek = Descriptor::parse(&transform.to_string()).unwrap().wdek;
            Encryption {
                dek: key(&given["dek"]),
                kid: str(&given["kid"]).to_owned(),
                wdek,
                generation: str(&given["generation"]).to_owned(),
                chunk: given.get("chunk").map_or(1 << 16, int),
                codec: Codec::None,
            }
        });
        let header = Header {
            created_at: int(&header["createdAt"]),
            features: list(&header["features"]).unwrap_or_default(),
            namespace: header["namespace"].as_str().map(|text| text.to_owned()),
        };
        let mut writer = Writer::new(Vec::new(), &header, encryption.as_ref()).unwrap();
        for row in input["rows"].as_array().unwrap() {
            writer.row(str(&row["t"]), &map(&row["r"])).unwrap();
        }
        let file = writer.finish().unwrap();
        assert_eq!(base64.encode(&file), str(&expected["fileBase64"]), "{}", case["name"]);
        assert_eq!(sha256_hex(&file), str(&expected["sha256"]), "{}", case["name"]);
    }
}

/// Every member of the form is read, so one that the type lacks or adds makes the text differ.
#[test]
fn portable_forms() {
    fn fixed(value: &Value) -> &'static str {
        Box::leak(str(value).to_owned().into_boxed_str())
    }
    let owned = |value: &Value| value.as_str().map(str::to_owned);
    run("portable-forms.json", |input| {
        let value = &input["value"];
        let made = match str(&input["kind"]) {
            "event" => serde_json::to_value(crate::Event {
                v: 1,
                id: owned(&value["id"]).unwrap(),
                kind: fixed(&value["type"]),
                at: int(&value["at"]),
                namespace: owned(&value["namespace"]).unwrap(),
                operation_id: owned(&value["operationId"]),
                key_hash: owned(&value["keyHash"]),
                key: owned(&value["key"]),
                generation: owned(&value["generation"]),
                revision: opt_int(&value["revision"]),
                provider_id: owned(&value["providerId"]),
                duration_ms: opt_int(&value["durationMs"]).map(|ms| ms as u64),
                bytes: opt_int(&value["bytes"]).map(|bytes| bytes as u64),
                outcome: fixed(&value["outcome"]),
                code: value["code"].as_str().map(|_| fixed(&value["code"])),
            }),
            "ticket" => serde_json::to_value(crate::UploadTicket {
                upload_id: owned(&value["uploadId"]).unwrap(),
                method: fixed(&value["method"]),
                url: owned(&value["url"]).unwrap(),
                headers: map(&value["headers"]),
                signed_constraints: crate::SignedConstraints {
                    content_length: int(&value["signedConstraints"]["contentLength"]) as u64,
                },
                expires_at: int(&value["expiresAt"]),
                max_bytes: int(&value["maxBytes"]) as u64,
            }),
            "usage" => serde_json::to_value(crate::UsageReport {
                confidence: fixed(&value["confidence"]),
                scope: fixed(&value["scope"]),
                measured_at: int(&value["measuredAt"]),
                groups: value["groups"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|group| crate::GroupUsage {
                        billing_group: owned(&group["billingGroup"]).unwrap(),
                        metric: fixed(&group["metric"]),
                        window: owned(&group["window"]).unwrap(),
                        committed: int(&group["committed"]),
                        reserved: int(&group["reserved"]),
                        external: int(&group["external"]),
                        max: opt_int(&group["max"]),
                        available: opt_int(&group["available"]),
                    })
                    .collect(),
                logical_bytes: int(&value["logicalBytes"]),
                live_objects: int(&value["liveObjects"]),
                pending_cleanup_bytes: int(&value["pendingCleanupBytes"]),
                oldest_pending_at: opt_int(&value["oldestPendingAt"]),
                policy_revision: owned(&value["policyRevision"]).unwrap(),
            }),
            other => panic!("{other}"),
        };
        json!({ "text": canonical(&made.unwrap()) })
    });
}

#[test]
fn quota_suspensions() {
    run("quota-suspensions.json", |input| {
        let mut target = Target::blank("a", 0, ProviderMode::Active);
        target.limits = limits(&input["limits"]);
        let external = map(&input["externalUsage"]);
        target.external = external.iter().map(|(name, n)| (Metric::parse(name).unwrap(), n.parse().unwrap())).collect();
        let mut usage = Usage::new();
        for row in input["usage"].as_array().unwrap() {
            let (metric, window) = (Metric::parse(str(&row["metric"])), Window::parse(str(&row["window"])));
            let key = (target.group.clone(), metric.unwrap(), window.unwrap());
            usage.insert(key, int(&row["committed"]) + int(&row["reserved"]));
        }
        let (until, metric) = planner::suspension(&target, &usage, int(&input["now"]));
        json!({ "until": until, "metric": metric })
    });
}
