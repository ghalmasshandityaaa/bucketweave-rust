#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[cfg(feature = "azblob")]
mod azblob;
mod body;
mod catalog;
mod client;
mod contract;
mod domain;
mod engine;
mod error;
#[cfg(all(feature = "fs", unix))]
mod fs;
#[cfg(feature = "gcs")]
mod gcs;
mod health;
#[cfg(feature = "_http")]
mod http;
#[cfg(any(feature = "s3", feature = "_http"))]
mod net;
pub mod ports;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "s3")]
mod s3_multipart;
#[cfg(test)]
mod tests;
// The examples of the reference are compiled like those of the README.
#[cfg(all(doctest, feature = "backup", feature = "sqlite", feature = "transforms", feature = "webhook"))]
#[doc = include_str!("../docs/reference.md")]
struct Reference;
mod usecases;
#[cfg(feature = "webhook")]
pub mod webhook;

pub use body::Body;
pub use catalog::Database;
pub use client::{Client, Config, ConfigChange, Migrations, PresignPutOptions, PutOptions};
pub use contract::{CONTRACT_VERSION, SCHEMA_VERSION};
pub use domain::cache::CacheStats;
pub use domain::config::{
    Costs, Credentials, CredentialsSource, OrderFn, OrderRequest, Overwrite, Provider, ProviderMode, QuotaMode, Retry,
    Rule, Strategy, Target, Timeouts,
};
pub use domain::event::Event;
pub use domain::failure::{self, Class};
pub use domain::lifecycle::{LifecycleRule, Noncurrent};
pub use domain::limits::{Limit, Metric, Window};
pub use domain::meter::RequestMetrics;
pub use domain::planner::{CandidateReport, Decision};
pub use domain::range::ByteRange;
pub use domain::state::Receipt;
#[cfg(feature = "transforms")]
pub use domain::transform::Codec;
pub use error::{Code, Error, NativeError, Result};
pub use health::ProviderHealth;
#[cfg(feature = "transforms")]
pub use ports::LocalKeys;
pub use usecases::admin::Admin;
pub use usecases::audit::{Audit, AuditEntry, AuditFilter, AuditReport};
pub use usecases::copies::{CopyInfo, Replicas};
pub use usecases::copying::{CopyOptions, MoveReceipt};
pub use usecases::direct::{SignedConstraints, TransferStatus, UploadTicket};
pub use usecases::drain::{Drain, DrainOptions, DrainPlan, DrainState};
pub use usecases::imports::{ImportMode, Imports, Ownership, ScanOptions, UpstreamObject, UpstreamPage};
pub use usecases::jobs::{JobFilter, JobInfo, Jobs, KeyResult};
pub use usecases::lifecycle::{
    Lifecycle, LifecycleAction, LifecycleBounds, LifecyclePlan, LifecyclePlanOptions, LifecycleResult,
};
pub use usecases::maintenance::{MaintenanceOptions, MaintenanceReport};
pub use usecases::metrics::Metrics;
pub use usecases::multipart::{MultipartOptions, MultipartSession, PartInfo, PartTicket, SignPartOptions, Uploads};
pub use usecases::outbox::{Outbox, OutboxEvent};
pub use usecases::portability::{
    ExportFolder, ExportOptions, ExportReport, ExportSink, ExportedObject, ImportReport, Portability, SyncConflict,
    SyncOptions, SyncReport,
};
pub use usecases::read::{
    Download, GetOptions, ListOptions, ListPage, Location, Object, ObjectInfo, PresignGetOptions, SignedDownload,
};
#[cfg(all(feature = "backup", feature = "sqlite"))]
pub use usecases::recovery::Recovery;
pub use usecases::relocation::{Relocated, Relocation};
pub use usecases::remove::DeleteReceipt;
pub use usecases::report::{ExplainOptions, GroupUsage, Inspection, ReadCandidate, ReadDecision, UsageReport};
#[cfg(feature = "transforms")]
pub use usecases::rewrap::{Encryption, RewrapOptions, RewrapReport};
pub use usecases::scrub::{CopyCheck, Scrub, ScrubOptions, ScrubReport};
#[cfg(feature = "transforms")]
pub use usecases::sealing::Transforms;
#[cfg(feature = "backup")]
pub use usecases::snapshots::{
    BackupOptions, BackupReport, Backups, RestoreOptions, RestoreProblem, RestoreReport, VerifyOptions, VerifyReport,
};
pub use usecases::versions::{PurgeOptions, PurgeReport, Retention, RetentionMode, VersionInfo, Versions};
