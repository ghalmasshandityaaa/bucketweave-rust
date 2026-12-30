//! Brings the CORS rules, versioning and staging expiry of the buckets to what a file says, for a
//! pipeline or Terraform.
//!
//! ```text
//! infrastructure buckets.json            print the changes: exit 2 if there are any
//! infrastructure buckets.json --apply    perform them: exit 0
//! ```
//!
//! Exit 1 is an error. One JSON document is printed in every case. The file names the environment
//! variables that hold the credentials, and in `want` what the bucket should have:
//!
//! ```json
//! {"namespace": "app", "providers": [
//!   {"id": "r2", "preset": "r2-standard", "accountId": "...", "bucket": "app",
//!    "credentialsEnv": {"accessKey": "R2_KEY_ID", "secretKey": "R2_SECRET"},
//!    "want": {"cors": [{"origins": ["https://app.example"], "methods": ["PUT"],
//!                       "headers": ["content-type"], "maxAgeSeconds": 3600}],
//!             "versioning": false, "stagingExpiryDays": 8}}]}
//! ```
//!
//! What `want` does not name is left alone. Buckets are not created: that stays with your
//! infrastructure tool. Give the job credentials that may administrate the buckets, which the serving
//! process should not have. The catalog of this command is in memory, so nothing is written to yours.

use bucketweave::ports::CorsRule;
use bucketweave::{Client, Config, Credentials, Database, Provider};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::process::ExitCode;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    namespace: String,
    providers: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Entry {
    id: String,
    preset: String,
    endpoint: Option<String>,
    region: Option<String>,
    account_id: Option<String>,
    bucket: String,
    managed_prefix: Option<String>,
    #[serde(default)]
    capabilities: BTreeMap<String, bool>,
    #[serde(default)]
    allow_insecure: bool,
    credentials_env: Variables,
    #[serde(default)]
    want: Want,
}

/// Names of environment variables.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Variables {
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Want {
    cors: Option<Vec<Rule>>,
    versioning: Option<bool>,
    staging_expiry_days: Option<u32>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Rule {
    origins: Vec<String>,
    methods: Vec<String>,
    #[serde(default)]
    headers: Vec<String>,
    #[serde(default)]
    max_age_seconds: u32,
}

impl From<Rule> for CorsRule {
    fn from(rule: Rule) -> Self {
        CorsRule {
            origins: rule.origins,
            methods: rule.methods,
            headers: rule.headers,
            max_age_seconds: rule.max_age_seconds,
        }
    }
}

enum Action {
    Cors(Vec<CorsRule>),
    Versioning(bool),
    StagingExpiry(u32),
}

/// One setting that differs.
#[derive(Serialize)]
struct Change {
    provider: String,
    setting: &'static str,
    current: Value,
    wanted: Value,
    applied: bool,
    #[serde(skip)]
    action: Action,
}

/// The text names a field, never a value.
struct Problem {
    code: String,
    detail: String,
}

fn wrong(detail: impl Into<String>) -> Problem {
    Problem { code: "INVALID_CONFIG".to_owned(), detail: detail.into() }
}

impl From<bucketweave::Error> for Problem {
    fn from(error: bucketweave::Error) -> Self {
        Problem { code: error.code().as_str().to_owned(), detail: error.to_string() }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let mut apply = false;
    let mut paths = Vec::new();
    for argument in std::env::args().skip(1) {
        match argument.as_str() {
            "--apply" => apply = true,
            _ => paths.push(argument),
        }
    }
    let [path] = paths.as_slice() else {
        eprintln!("usage: infrastructure FILE [--apply]");
        // Not 2, which means that changes are pending.
        return ExitCode::FAILURE;
    };
    let mut changes = Vec::new();
    let done = reconcile(path, apply, &mut changes).await;
    let mut report = json!({ "dryRun": !apply, "changes": changes });
    let code = match done {
        Err(problem) => {
            report["error"] = json!({ "code": problem.code, "detail": problem.detail });
            1
        }
        Ok(()) if !changes.is_empty() && !apply => 2,
        Ok(()) => 0,
    };
    println!("{report:#}");
    ExitCode::from(code)
}

async fn reconcile(path: &str, apply: bool, changes: &mut Vec<Change>) -> Result<(), Problem> {
    let text = std::fs::read(path).map_err(|_| wrong("the file cannot be read"))?;
    // The message of the parser can quote a value.
    let file: File = serde_json::from_slice(&text)
        .map_err(|error| wrong(format!("line {}: not such a document, or a field that is not known", error.line())))?;
    let mut config = Config::new(&file.namespace).database(Database::Path(":memory:".into())).allow_ephemeral(true);
    for entry in &file.providers {
        config = config.provider(provider(entry)?);
    }
    let client = Client::open(config).await?;
    // Everything is looked at before anything is changed.
    for entry in &file.providers {
        plan(&client, entry, changes).await?;
    }
    for change in changes.iter_mut().filter(|_| apply) {
        let admin = client.admin();
        match &change.action {
            Action::Cors(rules) => admin.set_cors(&change.provider, rules).await?,
            Action::Versioning(on) => admin.set_versioning(&change.provider, *on).await?,
            Action::StagingExpiry(days) => admin.expire_staging(&change.provider, *days).await?,
        }
        change.applied = true;
    }
    client.close().await;
    Ok(())
}

fn provider(entry: &Entry) -> Result<Provider, Problem> {
    let read = |field: &str, variable: &str| {
        // The variable is not named: somebody may have put the secret itself there.
        let missing = || wrong(format!("{}: credentialsEnv.{field} names a variable that is not set", entry.id));
        std::env::var(variable).ok().filter(|value| !value.is_empty()).ok_or_else(missing)
    };
    let names = &entry.credentials_env;
    let mut credentials =
        Credentials::new(read("accessKey", &names.access_key)?, read("secretKey", &names.secret_key)?);
    if let Some(variable) = &names.session_token {
        credentials = credentials.session_token(read("sessionToken", variable)?);
    }
    let mut provider = Provider::preset(&entry.id, &entry.preset)
        .bucket(&entry.bucket)
        .credentials(credentials)
        .allow_insecure(entry.allow_insecure);
    for (name, value) in &entry.capabilities {
        provider = provider.capability(name, *value);
    }
    if let Some(endpoint) = &entry.endpoint {
        provider = provider.endpoint(endpoint);
    }
    if let Some(region) = &entry.region {
        provider = provider.region(region);
    }
    if let Some(account) = &entry.account_id {
        provider = provider.account_id(account);
    }
    if let Some(prefix) = &entry.managed_prefix {
        provider = provider.managed_prefix(prefix);
    }
    Ok(provider)
}

async fn plan(client: &Client, entry: &Entry, changes: &mut Vec<Change>) -> Result<(), Problem> {
    let want = &entry.want;
    if want.cors.is_none() && want.versioning.is_none() && want.staging_expiry_days.is_none() {
        return Ok(());
    }
    let state = client.admin().inspect_bucket(&entry.id).await?;
    let unknown = |what: &str| wrong(format!("{}: the store does not report {what}", entry.id));
    if !state.exists {
        return Err(wrong(format!("{}: the bucket does not exist", entry.id)));
    }
    let mut add = |setting, current, wanted, action| {
        changes.push(Change { provider: entry.id.clone(), setting, current, wanted, applied: false, action });
    };
    if let Some(rules) = &want.cors {
        let rules: Vec<CorsRule> = rules.iter().cloned().map(Into::into).collect();
        let current = canonical(&state.cors.ok_or_else(|| unknown("CORS rules"))?);
        let wanted = canonical(&rules);
        if current != wanted {
            add("cors", current, wanted, Action::Cors(rules));
        }
    }
    if let Some(on) = want.versioning {
        let current = state.versioning.ok_or_else(|| unknown("versioning"))?;
        if current != on {
            add("versioning", current.into(), on.into(), Action::Versioning(on));
        }
    }
    if let Some(days) = want.staging_expiry_days.filter(|days| state.staging_expiry_days != Some(*days)) {
        add("stagingExpiryDays", state.staging_expiry_days.into(), days.into(), Action::StagingExpiry(days));
    }
    Ok(())
}

/// A form in which order and the case of header names do not count.
fn canonical(rules: &[CorsRule]) -> Value {
    let sorted = |list: &[String]| {
        let mut list = list.to_vec();
        list.sort();
        list
    };
    let mut out: Vec<Value> = rules
        .iter()
        .map(|rule| {
            let headers: Vec<_> = rule.headers.iter().map(|name| name.to_lowercase()).collect();
            json!({
                "origins": sorted(&rule.origins), "methods": sorted(&rule.methods),
                "headers": sorted(&headers), "maxAgeSeconds": rule.max_age_seconds,
            })
        })
        .collect();
    out.sort_by_key(Value::to_string);
    Value::Array(out)
}
