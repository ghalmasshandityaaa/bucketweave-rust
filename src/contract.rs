//! The embedded contract files. One copy, in `contract/v1`.

use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::LazyLock;

/// Version of the behavior contract this engine implements.
pub const CONTRACT_VERSION: u32 = 1;
/// Version of the SQL schema this engine reads and writes.
pub const SCHEMA_VERSION: i64 = 1;

const CORRUPT: &str = "the embedded contract files are valid";

#[derive(Deserialize)]
pub(crate) struct ErrorsFile {
    pub errors: Vec<ErrorEntry>,
    #[serde(rename = "failureClasses")]
    pub failure_classes: Vec<ClassEntry>,
    #[serde(rename = "upstreamCodes")]
    pub upstream_codes: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
pub(crate) struct ErrorEntry {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub uncertain: bool,
}

#[derive(Deserialize)]
pub(crate) struct ClassEntry {
    pub class: String,
    pub code: String,
}

#[derive(Deserialize)]
pub(crate) struct ProvidersFile {
    #[serde(rename = "catalogVersion")]
    pub catalog_version: String,
    #[serde(rename = "capabilityNames")]
    pub capability_names: Vec<String>,
    pub providers: BTreeMap<String, Preset>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Preset {
    pub driver: String,
    pub endpoint: Option<String>,
    pub region: RegionRule,
    pub path_style: bool,
    pub limits: Vec<PresetLimit>,
    pub operations: BTreeMap<String, Option<String>>,
    pub max_object_bytes: Option<String>,
    pub max_put_bytes: Option<String>,
    pub max_presign_seconds: Option<u32>,
    pub capabilities: BTreeMap<String, PresetCapability>,
    pub allowed_regions: Option<Vec<String>>,
}

#[derive(Deserialize)]
pub(crate) struct RegionRule {
    pub default: Option<String>,
    pub rule: String,
}

#[derive(Deserialize)]
pub(crate) struct PresetLimit {
    pub metric: String,
    pub window: String,
    pub max: String,
    #[serde(rename = "warnPercent")]
    pub warn_percent: Option<u8>,
}

#[derive(Deserialize)]
pub(crate) struct PresetCapability {
    /// `true`, `false` or `"unverified"`.
    pub value: Value,
}

#[derive(Deserialize)]
pub(crate) struct Manifest {
    pub migrations: Vec<Migration>,
}

#[derive(Deserialize)]
pub(crate) struct Migration {
    pub id: String,
    pub feature: String,
    #[serde(rename = "minReader")]
    pub min_reader: i64,
    #[serde(rename = "minWriter")]
    pub min_writer: i64,
    pub files: BTreeMap<String, MigrationFile>,
}

#[derive(Deserialize)]
pub(crate) struct MigrationFile {
    pub file: String,
    pub sha256: String,
}

#[derive(Deserialize)]
struct TablesFile {
    tables: Vec<Table>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Table {
    pub name: String,
    pub migration: String,
    pub primary_key: Vec<String>,
    pub columns: Vec<Column>,
}

#[derive(Deserialize)]
pub(crate) struct Column {
    pub name: String,
    /// `int64`, `bytes-key` or a text.
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub nullable: bool,
}

impl Table {
    /// The name in a snapshot.
    pub(crate) fn short(&self) -> &str {
        self.name.trim_start_matches("bucketweave_")
    }
}

pub(crate) static TABLES: LazyLock<Vec<Table>> = LazyLock::new(|| {
    let file: TablesFile = serde_json::from_str(include_str!("../contract/v1/schema/tables.json")).expect(CORRUPT);
    file.tables
});

pub(crate) static ERRORS: LazyLock<ErrorsFile> =
    LazyLock::new(|| serde_json::from_str(include_str!("../contract/v1/errors.json")).expect(CORRUPT));

pub(crate) static PROVIDERS: LazyLock<ProvidersFile> =
    LazyLock::new(|| serde_json::from_str(include_str!("../contract/v1/providers.json")).expect(CORRUPT));

pub(crate) static MANIFEST: LazyLock<Manifest> =
    LazyLock::new(|| serde_json::from_str(include_str!("../contract/v1/schema/manifest.json")).expect(CORRUPT));

macro_rules! sql_files {
    ($($file:literal),* $(,)?) => {
        /// The text of a migration file named in the manifest.
        pub(crate) fn sql_file(name: &str) -> &'static str {
            match name {
                $($file => include_str!(concat!("../contract/v1/schema/", $file)),)*
                _ => unreachable!("the manifest names only embedded files"),
            }
        }
    };
}

sql_files!(
    "sqlite/0001_core.sql",
    "sqlite/0002_versions.sql",
    "sqlite/0003_replicas.sql",
    "sqlite/0004_parts.sql",
    "sqlite/0005_jobs.sql",
    "sqlite/0006_outbox.sql",
    "sqlite/0007_audit.sql",
    "postgres/0001_core.sql",
    "postgres/0002_versions.sql",
    "postgres/0003_replicas.sql",
    "postgres/0004_parts.sql",
    "postgres/0005_jobs.sql",
    "postgres/0006_outbox.sql",
    "postgres/0007_audit.sql",
    "mysql/0001_core.sql",
    "mysql/0002_versions.sql",
    "mysql/0003_replicas.sql",
    "mysql/0004_parts.sql",
    "mysql/0005_jobs.sql",
    "mysql/0006_outbox.sql",
    "mysql/0007_audit.sql",
);
