//! The SQL catalog: one repository for SQLite, Postgres and MySQL.

mod db;
pub(crate) mod dump;
pub(crate) mod journal;
mod migrate;
#[cfg(feature = "mysql")]
mod mysql;
pub(crate) mod places;
pub(crate) mod records;
mod repo;
mod rows;

pub use db::Database;
pub(crate) use db::{Arg, Db, Fail, Row, Tx, TxFailed, args, bounded as db_bounded, key, transact};
#[cfg(all(test, feature = "sqlite"))]
pub(crate) use db::{EPHEMERAL, NETWORK, file_system_in, is_busy};
#[cfg(test)]
pub(crate) use db::{ROWS, STATEMENTS};
pub(crate) use migrate::{Features, Gate, History, SUPPORTED_FEATURES, activate, applied_ids, features_of, prepare};
pub(crate) use records::{Job, Part, Position, Reads, Replica, Version};
pub(crate) use repo::{Ledger, UsageRow};
pub(crate) use rows::{Route, Transfer};
