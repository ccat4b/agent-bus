pub mod agents;
pub mod artifacts;
pub mod messages;

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use rusqlite::Connection;

use crate::error::{BusError, BusResult};

const SCHEMA_SQL: &str = include_str!("schema.sql");
const SCHEMA_VERSION: i64 = 2;

/// Synchronous, cloneable SQLite WAL store.
///
/// Async callers MUST access `Store` through `HubState::db(...)` (`spawn_blocking`)
/// and NEVER hold a connection guard across `.await`.
#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
    max_hops: i64,
}

impl Store {
    pub fn open(path: &Path, max_hops: i64) -> BusResult<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path)?;
        Self::init_connection(conn, max_hops)
    }

    pub fn open_in_memory(max_hops: i64) -> BusResult<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init_connection(conn, max_hops)
    }

    fn init_connection(conn: Connection, max_hops: i64) -> BusResult<Self> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )?;

        let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version == 0 {
            conn.execute_batch(SCHEMA_SQL)?;
            conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        } else if version < SCHEMA_VERSION {
            if version < 2 {
                conn.execute("ALTER TABLE agents ADD COLUMN instance_id TEXT NULL", [])?;
            }
            conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        } else if version > SCHEMA_VERSION {
            return Err(BusError::Storage(format!(
                "unsupported database schema version {version} (max supported: {SCHEMA_VERSION})"
            )));
        }

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            max_hops,
        })
    }

    pub fn max_hops(&self) -> i64 {
        self.max_hops
    }

    pub fn health_check(&self) -> BusResult<bool> {
        let conn = self.lock_conn()?;
        let val: i64 = conn.query_row("SELECT 1", [], |row| row.get(0))?;
        Ok(val == 1)
    }

    pub(crate) fn lock_conn(&self) -> BusResult<MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| BusError::Storage("sqlite connection mutex poisoned".to_string()))
    }
}
