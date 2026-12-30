//! Reading from a backup while the database is away (EXTENSIONS section 8).

use super::read::{GetOptions, ListOptions, ListPage, Object, ObjectInfo};
use super::snapshots::{RestoreOptions, io, open_checked};
use crate::client::{Client, Config};
use crate::error::{Code, Error, Result};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncRead;

/// What a client over a backup can do: read.
///
/// The backup is in a private SQLite file that is deleted with it. Objects that were deleted or
/// replaced for good after the backup are not found.
pub struct Recovery {
    client: Client,
    created_at: i64,
    // Dropped after the last client.
    _folder: Arc<tempfile::TempDir>,
}

impl Recovery {
    /// Opens a backup while the database is away. `config` is that of the client; its database is
    /// not used. `CONFLICT` when the backup is older than `max_age`.
    ///
    /// The authorizer is not asked here: whoever has the backup can read it anyway. It is asked for
    /// every read, which then needs [`Recovery::for_principal`].
    pub async fn open(
        config: Config,
        source: impl AsyncRead + Unpin,
        max_age: Option<Duration>,
        options: RestoreOptions,
    ) -> Result<Recovery> {
        let max_age = max_age.map(|age| i64::try_from(age.as_millis()).unwrap_or(i64::MAX));
        let found = open_checked(source, &options).await?;
        let created_at = found.header.created_at;
        if max_age.is_some_and(|max| config.now().saturating_sub(created_at) > max) {
            return Err(Error::detail(Code::Conflict, "the snapshot is too old"));
        }
        let folder = tempfile::tempdir().map_err(io)?;
        let client = Client::open(config.for_recovery(folder.path().join("routes.sqlite3"))).await?;
        let restored = async {
            let engine = client.parts().0;
            engine.restore_snapshot(&engine.begin_unasked(None)?, found, false).await
        };
        if let Err(error) = restored.await {
            client.close().await;
            return Err(error);
        }
        Ok(Recovery { client, created_at, _folder: Arc::new(folder) })
    }

    /// The same backup for one caller, like [`Client::for_principal`].
    pub fn for_principal(&self, principal: impl Into<String>, attributes: BTreeMap<String, String>) -> Recovery {
        Recovery {
            client: self.client.for_principal(principal, attributes),
            created_at: self.created_at,
            _folder: self._folder.clone(),
        }
    }

    /// The moment the backup shows, ms since the epoch.
    pub fn created_at(&self) -> i64 {
        self.created_at
    }

    /// Like [`Client::get`].
    pub async fn get(&self, key: &str, options: GetOptions) -> Result<Object> {
        self.client.get(key, options).await
    }

    /// Like [`Client::head`].
    pub async fn head(&self, key: &str) -> Result<ObjectInfo> {
        self.client.head(key).await
    }

    /// Like [`Client::list`].
    pub async fn list(&self, options: ListOptions) -> Result<ListPage> {
        self.client.list(options).await
    }

    /// Closes it, also for the callers of [`Recovery::for_principal`], and deletes the private file with
    /// the last of them.
    pub async fn close(self) {
        self.client.close().await;
    }
}
