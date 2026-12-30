//! What a client can do. Each file is one group of operations on [`Engine`](crate::engine::Engine).

pub(crate) mod admin;
pub(crate) mod admission;
pub(crate) mod audit;
pub(crate) mod cleanup;
pub(crate) mod copies;
pub(crate) mod copying;
pub(crate) mod direct;
pub(crate) mod drain;
pub(crate) mod generations;
pub(crate) mod imports;
pub(crate) mod jobs;
pub(crate) mod journal;
pub(crate) mod lifecycle;
pub(crate) mod maintenance;
pub(crate) mod metrics;
pub(crate) mod multipart;
pub(crate) mod open;
pub(crate) mod outbox;
pub(crate) mod portability;
pub(crate) mod publish;
pub(crate) mod put;
pub(crate) mod read;
#[cfg(all(feature = "backup", feature = "sqlite"))]
pub(crate) mod recovery;
pub(crate) mod relocation;
pub(crate) mod remove;
pub(crate) mod report;
#[cfg(feature = "transforms")]
pub(crate) mod rewrap;
pub(crate) mod scrub;
pub(crate) mod sealing;
#[cfg(feature = "backup")]
pub(crate) mod snapshots;
pub(crate) mod versions;
