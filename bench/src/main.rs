//! The measurements of docs/benchmarks.md: `cargo run --release` in this directory, or with one of
//! `cold`, `speed`, `memory`, `requests`. Needs a local S3 store in the BW_S3_A_* variables, Linux,
//! and for the retry row the fault proxy of BW_FAULT_URL.

use aws_sdk_s3::config::{BehaviorVersion, Credentials as SdkCredentials, Region, StalledStreamProtectionConfig};
use aws_sdk_s3::config::{RequestChecksumCalculation, ResponseChecksumValidation, retry::RetryConfig};
use aws_sdk_s3::primitives::ByteStream;
use aws_smithy_http_client::tls;
use bucketweave::{
    Body, Client, Config, Credentials, Database, GetOptions, NativeError, PresignPutOptions, Provider, PutOptions,
};
use bytes::Bytes;
use futures_util::{StreamExt as _, stream};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

type Failed = Box<dyn std::error::Error + Send + Sync>;

const KB4: usize = 4096;
const MIB: usize = 1 << 20;

fn env(name: &str) -> Result<String, Failed> {
    std::env::var(name).map_err(|_| format!("{name} is needed").into())
}

fn unique() -> String {
    let now = std::time::UNIX_EPOCH.elapsed().unwrap_or_default().as_nanos();
    format!("{}-{now:x}", std::process::id())
}

/// On the disk of the repository: the temporary directory may be memory.
fn folder() -> Result<PathBuf, Failed> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/tmp").join(unique());
    std::fs::create_dir_all(&path)?;
    Ok(path)
}

fn provider(id: &str, endpoint: Option<String>) -> Result<Provider, Failed> {
    let endpoint = match endpoint {
        Some(url) => url,
        None => env("BW_S3_A_ENDPOINT")?,
    };
    Ok(Provider::preset(id, "seaweedfs")
        .endpoint(endpoint)
        .region(env("BW_S3_A_REGION")?)
        .bucket(env("BW_S3_A_BUCKET")?)
        .managed_prefix(format!("rust-bench/{id}-{}", unique()))
        .credentials(Credentials::new(env("BW_S3_A_ACCESS_KEY")?, env("BW_S3_A_SECRET_KEY")?))
        .allow_insecure(true))
}

fn config(database: Database) -> Config {
    Config::new("bench").database(database).allow_ephemeral(true)
}

async fn open(database: Database) -> Result<Client, Failed> {
    Ok(Client::open(config(database).provider(provider("a", None)?)).await?)
}

/// Deletes what a run stored.
async fn empty(client: &Client, keys: impl IntoIterator<Item = String>) -> Result<(), Failed> {
    for key in keys {
        client.delete(&key, None).await?;
    }
    while client.run_maintenance(Default::default()).await?.remaining > 0 {}
    client.close().await;
    Ok(())
}

/// The plain client, with the options that the library gives its own.
fn plain() -> Result<aws_sdk_s3::Client, Failed> {
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(tls::Provider::Rustls(tls::rustls_provider::CryptoMode::Ring))
        .build_https();
    let keys = SdkCredentials::new(env("BW_S3_A_ACCESS_KEY")?, env("BW_S3_A_SECRET_KEY")?, None, None, "bench");
    let config = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(env("BW_S3_A_ENDPOINT")?)
        .region(Region::new(env("BW_S3_A_REGION")?))
        .force_path_style(true)
        .http_client(http)
        .credentials_provider(keys)
        .retry_config(RetryConfig::disabled())
        .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
    Ok(aws_sdk_s3::Client::from_conf(config.build()))
}

/// User and system time of this process. The kernel counts in ticks of 10 ms.
fn cpu() -> Duration {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields: Vec<&str> = stat.rsplit(')').next().unwrap_or_default().split_whitespace().collect();
    let ticks: u64 = [11, 12].iter().filter_map(|&at| fields.get(at)?.parse::<u64>().ok()).sum();
    Duration::from_millis(ticks * 10)
}

fn kib(name: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|line| line.starts_with(name)).unwrap_or_default();
    line.split_whitespace().nth(1).and_then(|n| n.parse().ok()).unwrap_or(0)
}

fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1000.0
}

fn part(values: &mut [f64], part: f64) -> f64 {
    values.sort_by(f64::total_cmp);
    values[((values.len() - 1) as f64 * part).round() as usize]
}

#[derive(Default)]
struct Series {
    times: Vec<f64>,
    cpu: Duration,
}

enum Way {
    Plain(aws_sdk_s3::Client, String, String),
    Library(Client),
}

impl Way {
    async fn put(&self, key: &str, data: &Bytes) -> Result<(), Failed> {
        match self {
            Way::Plain(client, bucket, prefix) => {
                let request = client.put_object().bucket(bucket).key(format!("{prefix}/{key}"));
                let request = request.body(ByteStream::from(data.clone()));
                request.customize().disable_payload_signing().send().await?;
            }
            Way::Library(client) => {
                client.put(key, data.clone(), PutOptions::default()).await?;
            }
        }
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<usize, Failed> {
        Ok(match self {
            Way::Plain(client, bucket, prefix) => {
                let request = client.get_object().bucket(bucket).key(format!("{prefix}/{key}"));
                request.send().await?.body.collect().await?.into_bytes().len()
            }
            Way::Library(client) => client.get(key, GetOptions::default()).await?.body.bytes().await?.len(),
        })
    }
}

/// The ways take turns, so that what else the machine does meets all of them.
async fn speed() -> Result<(), Failed> {
    let folder = folder()?;
    let prefix = format!("rust-bench/plain-{}", unique());
    let ways = [
        ("plain client", Way::Plain(plain()?, env("BW_S3_A_BUCKET")?, prefix.clone())),
        ("library, SQLite file", Way::Library(open(Database::Path(folder.join("routes.sqlite3"))).await?)),
        ("library, SQLite in memory", Way::Library(open(Database::Url("sqlite::memory:".into())).await?)),
    ];
    println!("\n| | Way | p50, ms | p95, ms | Throughput at p50 | CPU per object, ms |\n|---|---|---|---|---|---|");
    for (size, label, rounds, count) in [(KB4, "4 KiB", 10, 40), (16 * MIB, "16 MiB", 8, 3)] {
        let data = Bytes::from((0..size).map(|n| (n % 251) as u8).collect::<Vec<u8>>());
        let mut found: BTreeMap<(usize, usize), Series> = BTreeMap::new();
        // The first round warms up and does not count.
        for round in 0..=rounds {
            for (at, (_, way)) in ways.iter().enumerate() {
                for (direction, is_put) in [true, false].into_iter().enumerate() {
                    let before = cpu();
                    let mut times = Vec::new();
                    for n in 0..count {
                        let key = format!("{label}/{round}/{n}");
                        let start = Instant::now();
                        if is_put {
                            way.put(&key, &data).await?;
                        } else {
                            assert_eq!(way.get(&key).await?, size);
                        }
                        times.push(ms(start.elapsed()));
                    }
                    if round > 0 {
                        let series = found.entry((direction, at)).or_default();
                        series.times.extend(times);
                        series.cpu += cpu() - before;
                    }
                }
            }
        }
        for ((direction, at), mut series) in found {
            let p50 = part(&mut series.times, 0.5);
            let rate = match size {
                KB4 => format!("{:.0} objects/s", 1000.0 / p50),
                _ => format!("{:.0} MiB/s", (size / MIB) as f64 * 1000.0 / p50),
            };
            println!(
                "| {} {label} | {} | {p50:.1} | {:.1} | {rate} | {:.1} |",
                ["put", "get"][direction],
                ways[at].0,
                part(&mut series.times, 0.95),
                ms(series.cpu) / series.times.len() as f64,
            );
        }
        for (_, way) in &ways {
            let keys = (0..=rounds).flat_map(|round| (0..count).map(move |n| format!("{label}/{round}/{n}")));
            match way {
                Way::Library(client) => {
                    for key in keys {
                        client.delete(&key, None).await?;
                    }
                }
                Way::Plain(client, bucket, prefix) => {
                    for key in keys {
                        client.delete_object().bucket(bucket).key(format!("{prefix}/{key}")).send().await?;
                    }
                }
            }
        }
    }
    for (_, way) in ways {
        if let Way::Library(client) = way {
            empty(&client, []).await?;
        }
    }
    Ok(std::fs::remove_dir_all(folder)?)
}

/// Runs this program again and returns the line of JSON that it prints.
fn child(args: &[&str]) -> Result<Value, Failed> {
    let output = std::process::Command::new(std::env::current_exe()?).args(args).output()?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
    }
    Ok(serde_json::from_slice(&output.stdout)?)
}

fn over_runs(runs: &[Value], field: &str, which: f64) -> f64 {
    let mut values: Vec<f64> = runs.iter().filter_map(|run| run[field].as_f64()).collect();
    part(&mut values, which)
}

/// One process: open, and a first put of one byte.
async fn cold_child(database: PathBuf) -> Result<(), Failed> {
    let started = Instant::now();
    // The prefix belongs to the catalog: the second process has to give the same one.
    let folder = database.parent().and_then(|at| at.file_name()).ok_or("path")?.to_string_lossy().into_owned();
    let prefix = format!("rust-bench/cold-{folder}-{}", database.file_stem().ok_or("path")?.to_string_lossy());
    let provider = provider("a", None)?.managed_prefix(prefix);
    let client = Client::open(config(Database::Path(database)).provider(provider)).await?;
    let opened = ms(started.elapsed());
    let resident = kib("VmRSS:");
    let key = unique();
    let start = Instant::now();
    client.put(&key, "x", PutOptions::default()).await?;
    let put = ms(start.elapsed());
    empty(&client, [key]).await?;
    println!("{}", json!({ "open": opened, "put": put, "rss": resident as f64 / 1024.0 }));
    Ok(())
}

fn cold() -> Result<(), Failed> {
    let folder = folder()?;
    let (mut new, mut old, mut process, mut idle) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for n in 0..15 {
        let database = folder.join(format!("{n}.sqlite3"));
        let database = database.to_str().ok_or("path")?;
        new.push(child(&["cold-child", database])?);
        let start = Instant::now();
        old.push(child(&["cold-child", database])?);
        process.push(json!({ "ms": ms(start.elapsed()) }));
        idle.push(child(&["idle-child"])?);
    }
    println!("\n| | median | p95 |\n|---|---|---|");
    for (name, runs, field) in [
        ("open, new SQLite file, ms", &new, "open"),
        ("open, existing file, ms", &old, "open"),
        ("first put of 1 byte, ms", &old, "put"),
        ("whole process: start, open, put, delete, maintenance, ms", &process, "ms"),
        ("RSS after open, MiB", &old, "rss"),
        ("RSS of the same program doing nothing, MiB", &idle, "rss"),
    ] {
        println!("| {name} | {:.1} | {:.1} |", over_runs(runs, field, 0.5), over_runs(runs, field, 0.95));
    }
    Ok(std::fs::remove_dir_all(folder)?)
}

/// `mib` MiB in pieces of 64 KiB, up and down again.
async fn memory_child(mib: usize) -> Result<(), Failed> {
    let folder = folder()?;
    let client = open(Database::Path(folder.join("routes.sqlite3"))).await?;
    let size = (mib * MIB) as u64;
    let body = Body::factory(size, move || async move {
        let chunk = |_| Ok::<_, NativeError>(Bytes::from(vec![7_u8; MIB / 16]));
        Ok::<_, NativeError>(stream::iter(0..mib * 16).map(chunk))
    });
    let key = unique();
    let start = cpu();
    client.put(&key, body, PutOptions::default()).await?;
    let mut content = client.get(&key, GetOptions::default()).await?.body;
    let mut read = 0;
    while let Some(chunk) = content.next().await {
        read += chunk?.len() as u64;
    }
    assert_eq!(read, size);
    let (peak, used) = (kib("VmHWM:") as f64 / 1024.0, ms(cpu() - start));
    empty(&client, [key]).await?;
    std::fs::remove_dir_all(folder)?;
    println!("{}", json!({ "peak": peak, "cpu": used }));
    Ok(())
}

fn memory() -> Result<(), Failed> {
    println!("\n| Object | peak RSS, MiB (median of 5 processes) | CPU, ms |\n|---|---|---|");
    for mib in [1, 256] {
        let runs = (0..5).map(|_| child(&["memory-child", &mib.to_string()])).collect::<Result<Vec<_>, _>>()?;
        println!("| {mib} MiB | {:.0} | {:.0} |", over_runs(&runs, "peak", 0.5), over_runs(&runs, "cpu", 0.5));
    }
    Ok(())
}

/// Requests of the library so far, and the bytes that count against a limit now.
async fn counted(client: &Client) -> Result<(String, i64), Failed> {
    let requests = client.metrics().snapshot(Duration::from_secs(300))?;
    let requests: Vec<String> = requests.iter().map(|m| format!("{} {}", m.count, m.operation)).collect();
    let groups = client.usage().await?.groups;
    let bytes = groups.iter().filter(|g| g.metric == "bytes").map(|g| g.committed + g.reserved).sum();
    Ok((requests.join(", "), bytes))
}

async fn row(name: &str, client: &Client, held: i64, keys: &[&str]) -> Result<(), Failed> {
    let (requests, after) = counted(client).await?;
    let size = MIB as f64 / 16.0;
    println!("| {name} | {requests} | {:.0} x | {:.0} x |", held as f64 / size, after as f64 / size);
    empty(client, keys.iter().map(|key| (*key).to_owned())).await
}

async fn requests() -> Result<(), Failed> {
    let folder = folder()?;
    let data = Bytes::from(vec![7_u8; MIB / 16]);
    // A new catalog for each row, so that only its requests and bytes are counted.
    let client = async |name: &str, change: fn(Config) -> Config, providers: Vec<Provider>| -> Result<Client, Failed> {
        let database = Database::Path(folder.join(format!("{name}.sqlite3")));
        let mut config = change(config(database));
        for provider in providers {
            config = config.provider(provider);
        }
        let client = Client::open(config).await?;
        client.metrics().start();
        Ok(client)
    };
    println!("\n| Operation, 64 KiB | Requests of the library | Room at most | Room afterwards |\n|---|---|---|---|");

    let one = client("put", |c| c, vec![provider("a", None)?]).await?;
    one.put("k", data.clone(), PutOptions::default()).await?;
    let held = counted(&one).await?.1;
    row("put", &one, held, &["k"]).await?;

    let direct = client("direct", |c| c, vec![provider("a", None)?]).await?;
    let options = PresignPutOptions { size: data.len() as u64, ..Default::default() };
    let ticket = direct.presign_put("k", options).await?;
    let mut request = reqwest::Client::new().put(&ticket.url).body(data.clone());
    for (name, value) in &ticket.headers {
        request = request.header(name, value);
    }
    request.send().await?.error_for_status()?;
    let held = counted(&direct).await?.1;
    direct.complete_upload(&ticket.upload_id, None).await?;
    let held = held.max(counted(&direct).await?.1);
    row("direct upload and its promotion", &direct, held, &["k"]).await?;

    let two_providers = vec![provider("a", None)?, provider("b", None)?.domain("other")];
    let two = client("copies", |c| c.copies(2, 2), two_providers).await?;
    two.put("k", data.clone(), PutOptions::default()).await?;
    let held = counted(&two).await?.1;
    row("put with two copies", &two, held, &["k"]).await?;

    if let Ok(control) = env("BW_FAULT_URL") {
        let slow_down = json!({
            "target": env("BW_S3_A_ENDPOINT")?,
            "rules": [{ "method": "PUT", "nth": 1, "action": "respond", "status": 503,
                "headers": { "Content-Type": "application/xml" }, "body": "<Error><Code>SlowDown</Code></Error>" }],
        });
        let http = reqwest::Client::new();
        let proxies = format!("{control}/_ctl/proxies");
        let proxy: Value = http.post(&proxies).json(&slow_down).send().await?.error_for_status()?.json().await?;
        let url = proxy["url"].as_str().ok_or("proxy")?.to_owned();
        let retry = client("retry", |c| c, vec![provider("a", Some(url))?]).await?;
        retry.put("k", data.clone(), PutOptions::default()).await?;
        let held = counted(&retry).await?.1;
        row("put, first request answered 503 SlowDown", &retry, held, &["k"]).await?;
        http.delete(format!("{proxies}/{}", proxy["id"].as_str().ok_or("proxy")?)).send().await?;
    }
    Ok(std::fs::remove_dir_all(folder)?)
}

#[tokio::main]
async fn main() -> Result<(), Failed> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["cold-child", database] => cold_child(database.into()).await,
        ["idle-child"] => {
            println!("{}", json!({ "rss": kib("VmRSS:") as f64 / 1024.0 }));
            Ok(())
        }
        ["memory-child", mib] => memory_child(mib.parse()?).await,
        wanted => {
            let is_wanted = |name| wanted.is_empty() || wanted.contains(&name);
            if is_wanted("cold") {
                cold()?;
            }
            if is_wanted("speed") {
                speed().await?;
            }
            if is_wanted("memory") {
                memory()?;
            }
            if is_wanted("requests") {
                requests().await?;
            }
            Ok(())
        }
    }
}
