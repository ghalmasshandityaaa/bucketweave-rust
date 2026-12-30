#[cfg(all(feature = "s3", feature = "azblob", feature = "gcs", feature = "fs", unix))]
mod adapters;
mod attempts;
#[cfg(feature = "backup")]
mod backup;
mod cache;
mod catalog;
mod combinations;
mod concurrency;
mod contract;
mod copies;
mod costs;
mod crash;
mod direct;
mod drain;
mod hooks;
mod imports;
mod jobs;
mod journal;
mod lifecycle;
mod multipart;
mod portability;
mod properties;
#[cfg(feature = "s3")]
mod proxy;
mod races;
mod reads;
mod relocation;
mod replicas;
mod rules;
#[cfg(feature = "s3")]
mod stores;
mod support;
#[cfg(feature = "transforms")]
mod transforms;
mod vectors;
mod versions;
