//! Connection manager for bb8 pool with rusqlite

use std::path::PathBuf;
use std::sync::Arc;

use rusqlite::Connection;
use tokio::sync::{Mutex, OnceCell, OwnedRwLockReadGuard, RwLock};

use crate::error::SqliteError;

/// Configuration for SQLite connections
#[derive(Clone, Debug)]
pub enum SqliteConfig {
    /// File-based database
    File(PathBuf),
    /// In-memory database (for testing)
    Memory,
}

/// Opens file connections for bb8 and owns one private-memory database.
pub struct SqliteConnectionManager {
    config: SqliteConfig,
    reset: Arc<RwLock<()>>,
    /// Pool expiry replaces handles without discarding the private database.
    /// Every handle shares the connection's mutex, including retained snapshots.
    memory: OnceCell<PooledConnection>,
}

impl SqliteConnectionManager {
    pub fn new(config: SqliteConfig) -> Self { Self { config, reset: Arc::default(), memory: OnceCell::new() } }

    pub fn file(path: impl Into<PathBuf>) -> Self { Self::new(SqliteConfig::File(path.into())) }

    pub fn memory() -> Self { Self::new(SqliteConfig::Memory) }

    fn create_connection(&self) -> Result<Connection, SqliteError> {
        let conn = match &self.config {
            SqliteConfig::File(path) => Connection::open(path)?,
            SqliteConfig::Memory => Connection::open_in_memory()?,
        };

        // Performance optimizations
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA foreign_keys=ON;
             PRAGMA cache_size=-64000;
             PRAGMA mmap_size=268435456;
             PRAGMA temp_store=MEMORY;",
        )?;
        crate::id_bytes::register(&conn)?;
        crate::order_keys::register(&conn)?;

        Ok(conn)
    }
}

/// A pooled SQLite connection wrapper
///
/// Wraps the rusqlite Connection in an Arc<Mutex> for thread-safe access
/// since rusqlite connections are not Send.
pub struct PooledConnection {
    inner: Arc<Mutex<Connection>>,
    reset: Arc<RwLock<()>>,
    /// A map writer keeps this between calls, including cancellation cleanup.
    reset_guard: Option<Arc<OwnedRwLockReadGuard<()>>>,
}

impl PooledConnection {
    /// Wrap `conn` with its own reset gate.
    pub fn new(conn: Connection) -> Self { Self::with_reset(conn, Arc::default()) }
    fn with_reset(conn: Connection, reset: Arc<RwLock<()>>) -> Self { Self { inner: Arc::new(Mutex::new(conn)), reset, reset_guard: None } }

    /// Keep reset protection across an entire native writer transaction.
    pub(crate) async fn hold_reset(&mut self) { self.reset_guard = Some(Arc::new(self.reset.clone().read_owned().await)); }

    pub(crate) fn release_reset(&mut self) { self.reset_guard = None; }

    /// Drain native calls on all connections, then run the reset exclusively.
    /// The blocking closure owns the guard even if its caller is cancelled.
    pub(crate) async fn reset<F, T>(&self, f: F) -> Result<T, SqliteError>
    where
        F: FnOnce(&mut Connection) -> Result<T, SqliteError> + Send + 'static,
        T: Send + 'static,
    {
        let reset = self.reset.clone().write_owned().await;
        self.run_protected(move |connection| {
            let _reset = reset;
            f(connection)
        })
        .await
    }

    /// Execute a function with the connection, as [`run`](Self::run) runs it.
    pub async fn with_connection<F, T>(&self, f: F) -> Result<T, SqliteError>
    where
        F: FnOnce(&Connection) -> Result<T, SqliteError> + Send + 'static,
        T: Send + 'static,
    {
        self.run(move |connection| f(connection)).await
    }

    /// Execute a function with mutable access to the connection, as
    /// [`run`](Self::run) runs it.
    pub async fn with_connection_mut<F, T>(&self, f: F) -> Result<T, SqliteError>
    where
        F: FnOnce(&mut Connection) -> Result<T, SqliteError> + Send + 'static,
        T: Send + 'static,
    {
        self.run(f).await
    }

    /// Run `f` on the connection, on a blocking thread, as every call into the
    /// connection runs: rusqlite's calls block. The connection's lock is taken
    /// before the thread, so that a closure whose caller is dropped once it
    /// holds the lock still runs before any later one on the connection, and
    /// so that no closure holds a thread while it waits for the lock: one that
    /// did could hold the last thread against the lock's holder, itself
    /// waiting for a thread.
    async fn run<F, T>(&self, f: F) -> Result<T, SqliteError>
    where
        F: FnOnce(&mut Connection) -> Result<T, SqliteError> + Send + 'static,
        T: Send + 'static,
    {
        let reset = match &self.reset_guard {
            Some(held) => held.clone(),
            None => Arc::new(self.reset.clone().read_owned().await),
        };
        self.run_protected(move |connection| {
            let _reset = reset;
            f(connection)
        })
        .await
    }

    async fn run_protected<F, T>(&self, f: F) -> Result<T, SqliteError>
    where
        F: FnOnce(&mut Connection) -> Result<T, SqliteError> + Send + 'static,
        T: Send + 'static,
    {
        let mut guard = self.inner.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || f(&mut guard)).await.map_err(|e| SqliteError::TaskJoin(e.to_string()))?
    }
}

impl Clone for PooledConnection {
    fn clone(&self) -> Self { Self { inner: self.inner.clone(), reset: self.reset.clone(), reset_guard: self.reset_guard.clone() } }
}

impl bb8::ManageConnection for SqliteConnectionManager {
    type Connection = PooledConnection;
    type Error = SqliteError;

    fn connect(&self) -> impl std::future::Future<Output = Result<Self::Connection, Self::Error>> + Send {
        async move {
            let open = || async {
                let manager = Self { config: self.config.clone(), reset: self.reset.clone(), memory: OnceCell::new() };
                let reset = manager.reset.clone().read_owned().await;
                tokio::task::spawn_blocking(move || {
                    let _reset = reset;
                    manager.create_connection().map(|c| PooledConnection::with_reset(c, manager.reset.clone()))
                })
                .await
                .map_err(|e| SqliteError::TaskJoin(e.to_string()))?
            };
            match &self.config {
                SqliteConfig::Memory => self.memory.get_or_try_init(open).await.cloned(),
                SqliteConfig::File(_) => open().await,
            }
        }
    }

    #[allow(refining_impl_trait)]
    fn is_valid<'a, 'b>(&'a self, conn: &'b mut Self::Connection) -> impl std::future::Future<Output = Result<(), Self::Error>> + Send {
        let conn = conn.clone();
        async move { conn.with_connection(|connection| connection.execute_batch("SELECT 1").map_err(SqliteError::from)).await }
    }

    fn has_broken(&self, _conn: &mut Self::Connection) -> bool { false }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::mpsc;

    use futures_util::FutureExt;
    use tokio::runtime::Builder;

    use super::*;

    /// A read made after a mutable call that still waits for a blocking
    /// thread sees that call's write: the call took the connection's lock
    /// before the thread, so the read waits behind it. Had the call taken the
    /// thread first, the read would have run ahead of the write.
    #[test]
    fn a_read_after_a_mutable_call_waiting_for_a_thread_sees_its_write() -> anyhow::Result<()> {
        let one_blocking_thread = || Builder::new_current_thread().max_blocking_threads(1).enable_all().build();
        let (occupied, free) = (one_blocking_thread()?, one_blocking_thread()?);

        free.block_on(async {
            let connection = PooledConnection::new(Connection::open_in_memory()?);
            connection
                .with_connection(|connection| Ok(connection.execute_batch("CREATE TABLE t (v INTEGER); INSERT INTO t VALUES (1)")?))
                .await?;

            let (release, released) = mpsc::channel::<()>();
            occupied.spawn_blocking(move || released.recv());

            // Queued on `occupied` for its one thread, and holding the lock.
            let writer = connection.clone();
            let mut write = pin!(writer.with_connection_mut(|connection| Ok(connection.execute_batch("UPDATE t SET v = 2")?)));
            {
                let _occupied = occupied.enter();
                assert!(write.as_mut().now_or_never().is_none(), "the write waits for the thread");
            }

            let mut read =
                pin!(connection.with_connection(|connection| Ok(connection.query_row("SELECT v FROM t", [], |row| row.get::<_, i64>(0))?)));
            assert!(read.as_mut().now_or_never().is_none(), "the read waits for the lock the write holds");

            release.send(())?;
            write.await?;
            assert_eq!(read.await?, 2, "the read sees the write that took the lock before it");
            Ok(())
        })
    }
}
