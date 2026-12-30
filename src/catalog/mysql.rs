//! A MySQL connection that goes back to its pool only when it is known to be at rest.
//!
//! sqlx forgets a `BEGIN` whose future was dropped, and a dropped call can leave the protocol in the
//! middle of an answer. Such a connection would take the next statements of somebody else, perhaps
//! of the application, into a transaction that nobody commits.

use sqlx::mysql::{MySqlConnection, MySqlPool};
use sqlx::pool::PoolConnection;
use sqlx::{Executor as _, MySql, Result};
use std::ops::{Deref, DerefMut};

pub(crate) struct Guarded {
    connection: PoolConnection<MySql>,
    /// Nothing is under way, and no transaction is open.
    at_rest: bool,
    single_use: bool,
}

impl Guarded {
    pub(crate) async fn acquire(pool: &MySqlPool) -> Result<Guarded> {
        Ok(Guarded { connection: pool.acquire().await?, at_rest: false, single_use: false })
    }

    /// Begins a transaction. With `single_use` the connection is closed afterwards.
    pub(crate) async fn begin(pool: &MySqlPool, isolation: &'static str, single_use: bool) -> Result<Guarded> {
        let mut guarded = Guarded::acquire(pool).await?;
        guarded.single_use = single_use;
        // Holds for the next transaction of this connection only.
        guarded.execute(isolation).await?;
        guarded.execute("START TRANSACTION").await?;
        Ok(guarded)
    }

    pub(crate) async fn commit(self) -> Result<()> {
        self.end("COMMIT").await
    }

    pub(crate) async fn rollback(self) -> Result<()> {
        self.end("ROLLBACK").await
    }

    async fn end(mut self, how: &'static str) -> Result<()> {
        self.execute(how).await?;
        self.release();
        Ok(())
    }

    /// The statements came to their end, so the pool may have the connection back.
    pub(crate) fn release(mut self) {
        self.at_rest = !self.single_use;
    }
}

impl Drop for Guarded {
    fn drop(&mut self) {
        if !self.at_rest {
            self.connection.close_on_drop();
        }
    }
}

impl Deref for Guarded {
    type Target = MySqlConnection;

    fn deref(&self) -> &MySqlConnection {
        &self.connection
    }
}

impl DerefMut for Guarded {
    fn deref_mut(&mut self) -> &mut MySqlConnection {
        &mut self.connection
    }
}
